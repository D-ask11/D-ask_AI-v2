-- D-ask usage ledger — register one price version (M11-3, ADR-022).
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
\if :{?supersedes_price_id} \else \set supersedes_price_id '' \endif
\if :{?correction_reason} \else \set correction_reason '' \endif

BEGIN;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true) \gset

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
  IF (SELECT version_num FROM public.alembic_version) IS DISTINCT FROM '0003' THEN
    RAISE EXCEPTION 'schema revision is not 0003';
  END IF;
END
$check$;

INSERT INTO public.llm_price_versions
  (price_id, model, effective_from, input_usd_per_mtok, cached_input_usd_per_mtok,
   output_usd_per_mtok, supersedes_price_id, correction_reason, source_url, source_checked_at)
VALUES
  (md5(random()::text || clock_timestamp()::text), :'model', :'effective_from'::timestamptz,
   :'input_usd'::numeric, NULLIF(:'cached_usd', '')::numeric, :'output_usd'::numeric,
   NULLIF(:'supersedes_price_id', ''), NULLIF(:'correction_reason', ''),
   :'source_url', :'source_checked_at'::timestamptz)
RETURNING price_id, model, effective_from, supersedes_price_id IS NOT NULL AS is_correction;

COMMIT;
