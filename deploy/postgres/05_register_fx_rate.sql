-- D-ask usage ledger — register one USD→KRW exchange rate for a month (M11-3, ADR-022).
--
-- WHO     the OWNER role. The runtime role has only SELECT on fx_rate_versions.
-- WHAT    appends exactly one row: the KRW-per-USD rate that applies to the Asia/Seoul calendar
--         month containing effective_from (use the month's first instant, 00:00+09:00). A month
--         without a rate has no KRW figure — USD stays the ledger's currency and a stale rate
--         from an earlier month is never carried forward. Take the rate from an official source
--         and name it in source_url; this script cannot check that and guesses nothing.
--
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> -v migrator=<owner role> \
--        -v effective_from='2026-11-01T00:00:00+09:00' -v krw_per_usd=<rate> \
--        -v source_url='https://…' -v source_checked_at='2026-10-27T10:00:00+09:00' \
--        -h 127.0.0.1 -p <port> -U <owner role> -d <database> -f 05_register_fx_rate.sql
--
--   CORRECTION: add -v supersedes_rate_id=<rate_id of the wrong row> -v correction_reason='<why>'
--   with the SAME effective_from as the row it fixes.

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
\if :{?effective_from} \else
  \echo 'missing -v effective_from=<timestamp with offset>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v effective_from'; END $$;
\endif
\if :{?krw_per_usd} \else
  \echo 'missing -v krw_per_usd=<rate>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v krw_per_usd'; END $$;
\endif
\if :{?source_url} \else
  \echo 'missing -v source_url=<official https URL>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v source_url'; END $$;
\endif
\if :{?source_checked_at} \else
  \echo 'missing -v source_checked_at=<when the source was read>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v source_checked_at'; END $$;
\endif
\if :{?supersedes_rate_id} \else \set supersedes_rate_id '' \endif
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

INSERT INTO public.fx_rate_versions
  (rate_id, krw_per_usd, effective_from, supersedes_rate_id, correction_reason,
   source_url, source_checked_at)
VALUES
  (md5(random()::text || clock_timestamp()::text), :'krw_per_usd'::numeric,
   :'effective_from'::timestamptz, NULLIF(:'supersedes_rate_id', ''),
   NULLIF(:'correction_reason', ''), :'source_url', :'source_checked_at'::timestamptz)
RETURNING rate_id, effective_from, supersedes_rate_id IS NOT NULL AS is_correction;

COMMIT;
