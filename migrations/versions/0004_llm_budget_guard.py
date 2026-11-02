"""Monthly budget guard: reservations, epochs, observations, and the response-verification columns
(M11-4 S4, ADR-023).

Revision ID: 0004
Revises: 0003

Three new append-only tables and two additive column sets on 0003's tables. Nothing existing is
rewritten, no row is updated, nothing is seeded, and no CHECK that already existed is touched.

    llm_budget_epochs         one row per process start (the guard's mode, the ledger flag, a
                              fingerprint of the configuration). Written by the runtime role; the
                              source of "when did unbroken guarded collection begin" and of the
                              SHADOW window (ADR-023 §3.5.2 D-2, §3.6).
    llm_budget_reservations   one row per reserved call, keyed by the call id the ledger row will
                              carry. The reservation is written *before* the provider is reached,
                              so a lost ledger write still leaves its worst-case amount. Written
                              by the runtime role; `reserved_usd` is already rounded up to the
                              column's scale by the caller (the database rounds to nearest, which
                              can round down).
    llm_budget_observations   the provider's own figure for [month start, cutoff): a checkpoint.
                              Written by the owner role only (the runtime role has SELECT).

    llm_price_versions        + six nullable columns attesting the assumptions the reservation rests
                              on (ADR-023 §3.3.2). All six are NULL (never attested: the model is
                              *unverified*) or all six are set. Existing rows stay NULL.
    llm_usage_ledger          + four nullable columns recording what a response said about itself
                              and whether that was verified (ADR-023 P-21): `response_model`,
                              `service_tier`, `response_check` (VERIFIED / UNVERIFIED /
                              NOT_APPLICABLE), `unverified_reasons`. **Rows written before this
                              revision keep all four NULL: they were never verified, and no
                              verdict is made up for them.** A reader treats NULL as unverified.
                              The `usage_status` CHECK also allows a fourth word, `NOT_SENT` (M11-4 R3,
                              review F-D): the adapter reported that it refused the call before any request
                              existed, so the call cost nothing. The constraint is replaced under a new name
                              (`ck_llm_usage_ledger_usage_status_0004`); downgrade refuses while such a row
                              exists.

Immutability is the same two layers as 0003: privileges (`deploy/postgres/02_grants.sql`) and
`dask_forbid_modify()` triggers on every new table (stopping the owner role too). The function is
0003's; this revision creates no function.

Downgrade refuses (the whole transaction is rolled back) while a new table holds a row, a price row
carries an attestation, or a ledger row carries a verification: it never deletes what a guard
recorded, and it never discards an attestation or a verdict. Ledger rows from before this revision
(all four columns NULL) do not stop it. Go forward, or export first.

Start-up requires the exact revision (`EXPECTED_SCHEMA_REVISION`): migrate first, then start a
release built for `0004`; a release built for `0003` refuses this database.
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

_NEW_TABLES = ("llm_budget_epochs", "llm_budget_reservations", "llm_budget_observations")

_MODEL_NAME = "'^[A-Za-z0-9][A-Za-z0-9._:/-]{0,99}$'"
_TIERS = "('auto', 'default', 'flex', 'scale', 'priority', 'fast')"  # the words the SDK names


def upgrade() -> None:
    op.execute(
        rf"""
        CREATE TABLE llm_budget_epochs (
            epoch_id           TEXT          NOT NULL,
            started_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
            environment        TEXT          NOT NULL,
            schema_revision    TEXT          NOT NULL,
            guard_mode         TEXT          NOT NULL,
            ledger_enabled     BOOLEAN       NOT NULL,
            model              TEXT,
            config_fingerprint TEXT          NOT NULL,
            budget_krw         NUMERIC(20,4) NOT NULL,
            usable_ratio       NUMERIC(6,4)  NOT NULL,
            CONSTRAINT pk_llm_budget_epochs PRIMARY KEY (epoch_id),
            CONSTRAINT ck_llm_budget_epochs_epoch_id CHECK (epoch_id ~ '^[0-9a-f]{{32}}$'),
            CONSTRAINT ck_llm_budget_epochs_environment
                CHECK (environment ~ '^[a-z][a-z0-9_-]{{0,31}}$'),
            CONSTRAINT ck_llm_budget_epochs_schema_revision CHECK (schema_revision ~ '^[0-9]{{4}}$'),
            CONSTRAINT ck_llm_budget_epochs_guard_mode
                CHECK (guard_mode IN ('OFF', 'SHADOW', 'ENFORCE')),
            CONSTRAINT ck_llm_budget_epochs_model_name
                CHECK (model IS NULL OR model ~ {_MODEL_NAME}),
            CONSTRAINT ck_llm_budget_epochs_fingerprint CHECK (config_fingerprint ~ '^[0-9a-f]{{64}}$'),
            CONSTRAINT ck_llm_budget_epochs_budget CHECK (budget_krw >= 0),
            CONSTRAINT ck_llm_budget_epochs_ratio CHECK (usable_ratio > 0 AND usable_ratio <= 1)
        )
        """
    )
    # The guard reads ONE epoch of the history on every reservation: the first of the current run (M11-4 R4). Two
    # indexes make that two B-tree probes whatever the number of starts: the ordering with the tie-break the run has always
    # had, and a partial index of only the epochs that break a run (the guard off, or the ledger off), so "the last break"
    # is found without looking at the epochs after it. Performance only: the answer does not depend on either.
    op.execute("CREATE INDEX ix_llm_budget_epochs_started_at ON llm_budget_epochs (started_at, epoch_id)")
    op.execute(
        "CREATE INDEX ix_llm_budget_epochs_breaks ON llm_budget_epochs (started_at DESC, epoch_id DESC) "
        "WHERE guard_mode = 'OFF' OR ledger_enabled IS NOT TRUE"
    )

    op.execute(
        rf"""
        CREATE TABLE llm_budget_reservations (
            call_id             TEXT           NOT NULL,
            occurred_at         TIMESTAMPTZ    NOT NULL,
            reserved_at         TIMESTAMPTZ    NOT NULL DEFAULT now(),
            purpose             TEXT           NOT NULL,
            model               TEXT           NOT NULL,
            price_id            TEXT           NOT NULL,
            reserved_usd        NUMERIC(20,10) NOT NULL,
            input_bound_tokens  BIGINT         NOT NULL,
            output_bound_tokens BIGINT         NOT NULL,
            epoch_id            TEXT           NOT NULL,
            limit_usd           NUMERIC(20,10) NOT NULL,
            spent_before_usd    NUMERIC(20,10) NOT NULL,
            CONSTRAINT pk_llm_budget_reservations PRIMARY KEY (call_id),
            CONSTRAINT fk_llm_budget_reservations_price
                FOREIGN KEY (price_id) REFERENCES llm_price_versions (price_id),
            CONSTRAINT fk_llm_budget_reservations_epoch
                FOREIGN KEY (epoch_id) REFERENCES llm_budget_epochs (epoch_id),
            CONSTRAINT ck_llm_budget_reservations_call_id CHECK (call_id ~ '^[0-9a-f]{{32}}$'),
            CONSTRAINT ck_llm_budget_reservations_purpose
                CHECK (purpose IN ('GENERATION', 'CONTEXTUALIZE')),
            CONSTRAINT ck_llm_budget_reservations_model_name CHECK (model ~ {_MODEL_NAME}),
            CONSTRAINT ck_llm_budget_reservations_amounts
                CHECK (reserved_usd >= 0 AND limit_usd >= 0 AND spent_before_usd >= 0),
            CONSTRAINT ck_llm_budget_reservations_bounds
                CHECK (input_bound_tokens >= 0 AND output_bound_tokens >= 1)
        )
        """
    )
    op.execute(
        "CREATE INDEX ix_llm_budget_reservations_occurred_at ON llm_budget_reservations (occurred_at)"
    )
    op.execute(
        "CREATE INDEX ix_llm_budget_reservations_model_occurred_at "
        "ON llm_budget_reservations (model, occurred_at)"
    )

    op.execute(
        r"""
        CREATE TABLE llm_budget_observations (
            observation_id     TEXT           NOT NULL,
            month              TEXT           NOT NULL,
            purpose            TEXT           NOT NULL,
            cutoff_at          TIMESTAMPTZ    NOT NULL,
            external_spend_usd NUMERIC(20,10) NOT NULL,
            observed_at        TIMESTAMPTZ    NOT NULL,
            provider_view      TEXT           NOT NULL,
            scope_description  TEXT           NOT NULL,
            evidence_ref       TEXT           NOT NULL,
            source_note        TEXT           NOT NULL,
            key_scope_attested BOOLEAN        NOT NULL,
            entered_at         TIMESTAMPTZ    NOT NULL DEFAULT now(),
            CONSTRAINT pk_llm_budget_observations PRIMARY KEY (observation_id),
            -- Two observations of one cutoff would count the same interval twice (ADR-023 V-5).
            CONSTRAINT uq_llm_budget_observations_cutoff UNIQUE (month, cutoff_at),
            CONSTRAINT ck_llm_budget_observations_observation_id
                CHECK (observation_id ~ '^[0-9a-f]{32}$'),
            CONSTRAINT ck_llm_budget_observations_month
                CHECK (month ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
            CONSTRAINT ck_llm_budget_observations_purpose
                CHECK (purpose IN ('BASELINE', 'RECONCILIATION')),
            CONSTRAINT ck_llm_budget_observations_amount CHECK (external_spend_usd >= 0),
            CONSTRAINT ck_llm_budget_observations_order CHECK (cutoff_at <= observed_at),
            CONSTRAINT ck_llm_budget_observations_text_not_blank
                CHECK (provider_view ~ '\S' AND scope_description ~ '\S'
                       AND evidence_ref ~ '\S' AND source_note ~ '\S'),
            -- The figure covers a dedicated key or project; a row that does not say so is refused.
            CONSTRAINT ck_llm_budget_observations_key_scope CHECK (key_scope_attested IS TRUE)
        )
        """
    )

    # --- the attestation of the assumptions, carried by a price version (ADR-023 §3.3.2) ----------
    op.execute(
        """
        ALTER TABLE llm_price_versions
            ADD COLUMN budget_assumption_set   TEXT,
            ADD COLUMN service_tier_policy     TEXT,
            ADD COLUMN dedicated_key_attested  BOOLEAN,
            ADD COLUMN regional_processing     TEXT,
            ADD COLUMN assumption_evidence_urls TEXT,
            ADD COLUMN assumption_checked_at   TIMESTAMPTZ
        """
    )
    op.execute(
        """
        ALTER TABLE llm_price_versions
            ADD CONSTRAINT ck_llm_price_versions_assumption_all_or_none
                CHECK (num_nonnulls(budget_assumption_set, service_tier_policy, dedicated_key_attested,
                                    regional_processing, assumption_evidence_urls,
                                    assumption_checked_at) IN (0, 6))
        """
    )
    op.execute(
        r"""
        ALTER TABLE llm_price_versions
            ADD CONSTRAINT ck_llm_price_versions_assumption_values
                CHECK (budget_assumption_set IS NULL
                       OR COALESCE(budget_assumption_set ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
                                   AND service_tier_policy IN ('PINNED_DEFAULT', 'PROJECT_ATTESTED_DEFAULT')
                                   AND dedicated_key_attested IS TRUE
                                   AND regional_processing IN ('NONE', 'UPLIFT_ACCEPTED')
                                   AND assumption_evidence_urls ~ '^https://\S+(\nhttps://\S+)*$',
                                   FALSE))
        """
    )

    # --- what a response said about itself (ADR-023 P-21) -----------------------------------------
    op.execute(
        """
        ALTER TABLE llm_usage_ledger
            ADD COLUMN response_model     TEXT,
            ADD COLUMN service_tier       TEXT,
            ADD COLUMN response_check     TEXT,
            ADD COLUMN unverified_reasons TEXT[]
        """
    )
    op.execute(
        f"""
        ALTER TABLE llm_usage_ledger
            ADD CONSTRAINT ck_llm_usage_ledger_response_model_name
                CHECK (response_model IS NULL OR response_model ~ {_MODEL_NAME}),
            ADD CONSTRAINT ck_llm_usage_ledger_service_tier
                CHECK (service_tier IS NULL OR service_tier IN {_TIERS}),
            ADD CONSTRAINT ck_llm_usage_ledger_response_check
                CHECK (response_check IS NULL
                       OR response_check IN ('VERIFIED', 'UNVERIFIED', 'NOT_APPLICABLE')),
            ADD CONSTRAINT ck_llm_usage_ledger_unverified_reasons
                CHECK (unverified_reasons IS NULL
                       OR unverified_reasons <@ ARRAY['SERVICE_TIER', 'RESPONSE_MODEL']::text[])
        """
    )
    # NOT_SENT (M11-4 R3): the adapter refused the call before any request existed, so it cost nothing. 0003's
    # `ck_llm_usage_ledger_usage_status` allowed three words; it is replaced by one that allows four, under a NEW name so
    # that a database created from an earlier draft of this revision (which lacks the word) fails the start-up catalog
    # check instead of silently refusing to record the settlement. The token-shape CHECKs already fit: tokens exist
    # exactly under REPORTED.
    op.execute(
        """
        ALTER TABLE llm_usage_ledger
            DROP CONSTRAINT ck_llm_usage_ledger_usage_status,
            ADD CONSTRAINT ck_llm_usage_ledger_usage_status_0004
                CHECK (usage_status IN ('REPORTED', 'UNAVAILABLE', 'NO_RESPONSE', 'NOT_SENT'))
        """
    )
    op.execute(
        """
        ALTER TABLE llm_usage_ledger
            ADD CONSTRAINT ck_llm_usage_ledger_verification_shape
                -- A CHECK passes when its expression is NULL, so the whole expression is forced to a
                -- definite true or false: a NULL in any column must never let a branch "not fail".
                CHECK (COALESCE(
                    -- never verified: a row from before this revision, or one that carries no verdict
                    (response_check IS NULL AND response_model IS NULL AND service_tier IS NULL
                     AND unverified_reasons IS NULL)
                    -- no response was observed (or no request was made): nothing to verify, and nothing the
                    -- response said
                    OR (response_check = 'NOT_APPLICABLE' AND usage_status IN ('NO_RESPONSE', 'NOT_SENT')
                        AND response_model IS NULL AND service_tier IS NULL
                        AND unverified_reasons = ARRAY[]::text[])
                    -- a response whose tier and model were what was priced
                    OR (response_check = 'VERIFIED' AND usage_status NOT IN ('NO_RESPONSE', 'NOT_SENT')
                        AND response_model IS NOT NULL AND service_tier IS NOT NULL
                        AND unverified_reasons = ARRAY[]::text[])
                    -- a response that was not: it says why
                    OR (response_check = 'UNVERIFIED' AND usage_status NOT IN ('NO_RESPONSE', 'NOT_SENT')
                        AND cardinality(unverified_reasons) > 0)
                , FALSE))
        """
    )

    for table in _NEW_TABLES:
        op.execute(
            f"CREATE TRIGGER trg_{table}_no_modify BEFORE UPDATE OR DELETE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION dask_forbid_modify()"
        )
        op.execute(
            f"CREATE TRIGGER trg_{table}_no_truncate BEFORE TRUNCATE ON {table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION dask_forbid_modify()"
        )


def downgrade() -> None:
    # Refuse, loudly and atomically, rather than delete what a guard recorded or discard an
    # attestation or a verdict. Ledger rows from before 0004 (all four columns NULL) are fine.
    op.execute(
        r"""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM llm_budget_epochs)
               OR EXISTS (SELECT 1 FROM llm_budget_reservations)
               OR EXISTS (SELECT 1 FROM llm_budget_observations) THEN
                RAISE EXCEPTION
                    'cannot downgrade 0004: a budget epoch, reservation or observation exists; export them first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            IF EXISTS (SELECT 1 FROM llm_price_versions
                        WHERE num_nonnulls(budget_assumption_set, service_tier_policy,
                                           dedicated_key_attested, regional_processing,
                                           assumption_evidence_urls, assumption_checked_at) > 0) THEN
                RAISE EXCEPTION
                    'cannot downgrade 0004: a price version carries an assumption attestation; export it first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            IF EXISTS (SELECT 1 FROM llm_usage_ledger WHERE usage_status = 'NOT_SENT') THEN
                RAISE EXCEPTION
                    'cannot downgrade 0004: a ledger row records a call that was not sent; export it first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
            IF EXISTS (SELECT 1 FROM llm_usage_ledger
                        WHERE num_nonnulls(response_model, service_tier, response_check,
                                           unverified_reasons) > 0) THEN
                RAISE EXCEPTION
                    'cannot downgrade 0004: a ledger row carries a response verification; export it first'
                    USING ERRCODE = 'restrict_violation';
            END IF;
        END
        $$
        """
    )
    for table in reversed(_NEW_TABLES):
        op.execute(f"DROP TABLE {table}")
    op.execute(
        """
        ALTER TABLE llm_usage_ledger
            DROP CONSTRAINT ck_llm_usage_ledger_usage_status_0004,
            ADD CONSTRAINT ck_llm_usage_ledger_usage_status
                CHECK (usage_status IN ('REPORTED', 'UNAVAILABLE', 'NO_RESPONSE'))
        """
    )
    # Dropping a column drops the CHECKs that name it.
    op.execute(
        """
        ALTER TABLE llm_usage_ledger
            DROP COLUMN unverified_reasons,
            DROP COLUMN response_check,
            DROP COLUMN service_tier,
            DROP COLUMN response_model
        """
    )
    op.execute(
        """
        ALTER TABLE llm_price_versions
            DROP COLUMN assumption_checked_at,
            DROP COLUMN assumption_evidence_urls,
            DROP COLUMN regional_processing,
            DROP COLUMN dedicated_key_attested,
            DROP COLUMN service_tier_policy,
            DROP COLUMN budget_assumption_set
        """
    )
