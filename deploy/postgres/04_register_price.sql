-- D-ask usage ledger — register one price version (M11-3, ADR-022; M11-4 attestation, ADR-023 §3.3.2).
--
-- WHO     the OWNER role (the one that ran `alembic upgrade head`). The runtime role has only
--         SELECT on llm_price_versions and can never run this.
-- WHEN    the provider published a price (a CHANGE), or a registered row was entered wrongly
--         (a CORRECTION). Nothing is built in or seeded: a call with no registered price is
--         counted as UNKNOWN spend, never as free.
-- WHAT    appends exactly one row. It never updates or deletes one (the table's triggers would
--         refuse). Every value comes from an official source the operator names in source_url;
--         this script cannot check that, and nothing here guesses a price.
--
--   CHANGE (the provider's price changed from effective_from; earlier calls keep the old price):
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> -v migrator=<owner role> \
--        -v model=<configured model name> -v effective_from='2026-11-01T00:00:00+09:00' \
--        -v input_usd=<USD per 1M input tokens> [-v cached_usd=<USD per 1M cached input tokens>] \
--        -v output_usd=<USD per 1M output tokens> \
--        -v source_url='https://…' -v source_checked_at='2026-10-27T10:00:00+09:00' \
--        -h 127.0.0.1 -p <port> -U <owner role> -d <database> -f 04_register_price.sql
--
--   CORRECTION (an entry error): the same, plus
--        -v supersedes_price_id=<price_id of the wrong row> -v correction_reason='<why>'
--   with the SAME model and effective_from as the row it fixes. The wrong row stays, superseded.
--   A row can be corrected once; correct the correction instead of forking.
--
-- cached_usd may be left out when the provider publishes no cached rate; calls that used cached
-- tokens are then unknown spend (CACHED_PRICE_MISSING), not priced at the full input rate.
--
-- ATTESTATION (optional, all six or none; ADR-023 §3.3.2). A price row may also attest that the
-- assumptions the budget guard's reservation rests on were checked. A model whose head price row
-- carries no attestation is UNVERIFIED and the guard blocks it; re-verifying without a price change
-- is a new CHANGE row with the same numbers, a new effective_from and a new attestation:
--        -v assumption_set=budget-assumptions-v1 \
--        -v service_tier_policy=PINNED_DEFAULT|PROJECT_ATTESTED_DEFAULT \
--        -v dedicated_key_attested=true -v regional_processing=NONE|UPLIFT_ACCEPTED \
--        -v evidence_urls='https://…|https://…' -v assumption_checked_at='2026-10-27T10:00:00+09:00'
-- `evidence_urls` is a `|`-separated list of https URLs. Giving some of the six and not the others
-- is refused, and so is `dedicated_key_attested` other than `true`. This script cannot check the
-- evidence; whoever runs it is the one attesting.

\set ON_ERROR_STOP on
\set VERBOSITY terse

-- A missing value must fail the run (non-zero exit), not just print: a registration that
-- silently did nothing would look like one that worked.

\if :{?db} \else
  \echo 'missing -v db=<database>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v db'; END $$;
\endif
\if :{?expected_port} \else
  \echo 'missing -v expected_port=<port>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v expected_port'; END $$;
\endif
\if :{?migrator} \else
  \echo 'missing -v migrator=<owner role>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v migrator'; END $$;
\endif
\if :{?model} \else
  \echo 'missing -v model=<configured model name>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v model'; END $$;
\endif
\if :{?effective_from} \else
  \echo 'missing -v effective_from=<timestamp with offset>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v effective_from'; END $$;
\endif
\if :{?input_usd} \else
  \echo 'missing -v input_usd=<USD per 1M input tokens>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v input_usd'; END $$;
\endif
\if :{?output_usd} \else
  \echo 'missing -v output_usd=<USD per 1M output tokens>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v output_usd'; END $$;
\endif
\if :{?source_url} \else
  \echo 'missing -v source_url=<official https URL>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v source_url'; END $$;
\endif
\if :{?source_checked_at} \else
  \echo 'missing -v source_checked_at=<when the source was read>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v source_checked_at'; END $$;
\endif
\if :{?cached_usd} \else \set cached_usd '' \endif
\if :{?assumption_set} \else \set assumption_set '' \endif
\if :{?service_tier_policy} \else \set service_tier_policy '' \endif
\if :{?dedicated_key_attested} \else \set dedicated_key_attested '' \endif
\if :{?regional_processing} \else \set regional_processing '' \endif
\if :{?evidence_urls} \else \set evidence_urls '' \endif
\if :{?assumption_checked_at} \else \set assumption_checked_at '' \endif
\if :{?supersedes_price_id} \else \set supersedes_price_id '' \endif
\if :{?correction_reason} \else \set correction_reason '' \endif

BEGIN;

-- psql does not substitute :'variables' inside a $$-quoted body, so the checks below read their
-- inputs from these settings.
SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true),
       set_config('dask_prov.attestation_given',
                  num_nonnulls(NULLIF(:'assumption_set', ''), NULLIF(:'service_tier_policy', ''),
                               NULLIF(:'dedicated_key_attested', ''), NULLIF(:'regional_processing', ''),
                               NULLIF(:'evidence_urls', ''), NULLIF(:'assumption_checked_at', ''))::text,
                  true) \gset

DO $check$
BEGIN
  IF current_database() <> current_setting('dask_prov.db') THEN
    RAISE EXCEPTION 'connected database is not the one named by -v db';
  END IF;
  IF current_setting('port') <> current_setting('dask_prov.port') THEN
    RAISE EXCEPTION 'the server answers on a different port than -v expected_port';
  END IF;
  IF current_user <> current_setting('dask_prov.migrator') THEN
    RAISE EXCEPTION 'run this step as the owner role';
  END IF;
  IF (SELECT version_num FROM public.alembic_version) IS DISTINCT FROM '0004' THEN
    RAISE EXCEPTION 'schema revision is not 0004';
  END IF;
  -- The attestation is all six values or none: a half-attested model is not an attested one.
  IF current_setting('dask_prov.attestation_given')::int NOT IN (0, 6) THEN
    RAISE EXCEPTION 'the attestation needs all of assumption_set, service_tier_policy, dedicated_key_attested, regional_processing, evidence_urls and assumption_checked_at, or none of them';
  END IF;
END
$check$;

INSERT INTO public.llm_price_versions
  (price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok,
   output_usd_per_mtok, supersedes_price_id, correction_reason, source_url, source_checked_at,
   budget_assumption_set, service_tier_policy, dedicated_key_attested, regional_processing,
   assumption_evidence_urls, assumption_checked_at)
VALUES
  (md5(random()::text || clock_timestamp()::text), :'model', :'effective_from'::timestamptz,
   :'input_usd'::numeric, NULLIF(:'cached_usd', '')::numeric, :'output_usd'::numeric,
   NULLIF(:'supersedes_price_id', ''), NULLIF(:'correction_reason', ''),
   :'source_url', :'source_checked_at'::timestamptz,
   NULLIF(:'assumption_set', ''), NULLIF(:'service_tier_policy', ''),
   NULLIF(:'dedicated_key_attested', '')::boolean, NULLIF(:'regional_processing', ''),
   NULLIF(replace(:'evidence_urls', '|', E'\n'), ''), NULLIF(:'assumption_checked_at', '')::timestamptz)
RETURNING price_id, model, effective_from, supersedes_price_id IS NOT NULL AS is_correction,
          budget_assumption_set IS NOT NULL AS is_attested;

COMMIT;
