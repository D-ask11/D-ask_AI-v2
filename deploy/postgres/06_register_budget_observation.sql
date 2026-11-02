-- D-ask budget guard — register one external observation, a checkpoint (M11-4 S4, ADR-023 §3.4).
--
-- WHO     the OWNER role (the one that ran `alembic upgrade head`). The runtime role has only
--         SELECT on llm_budget_observations and can never run this.
-- WHEN    at the first activation of the budget guard (the baseline), and again at each
--         reconciliation with the provider's own usage figure (ADR-023 §3.5.2 D-4).
-- WHAT    appends exactly one row: the provider's total usage cost, in USD, for
--         [the month's start, cutoff_at), across **every key and project this service used** in
--         that interval (a month in which the service moved to a new dedicated key includes the
--         old key's usage, and if the old key was shared with other work, all of it: over-counting
--         is the safe direction). Every call that STARTED before cutoff_at is inside the figure;
--         every call from cutoff_at on is the guard's to count. It never updates or deletes a row
--         (the table's triggers would refuse), and nothing here guesses a figure.
--
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> -v migrator=<owner role> \
--        -v month=2026-11 -v purpose=BASELINE|RECONCILIATION \
--        -v cutoff_at='2026-11-15T00:00:00+09:00' -v external_spend_usd=<USD, before tax and credits> \
--        -v observed_at='2026-11-16T09:00:00+09:00' \
--        -v provider_view='<which provider usage view was read>' \
--        -v scope_description='<every key/project summed>' \
--        -v evidence_ref='<where the evidence is kept: a path or a hash, not the figure's screenshot itself>' \
--        -v source_note='<who read it, and anything a reviewer should know>' \
--        -v key_scope_attested=true \
--        -h 127.0.0.1 -p <port> -U <owner role> -d <database> -f 06_register_budget_observation.sql
--
-- This script judges only the TIMES it is given (below). It does not judge the figure: the guard
-- applies ADR-023's rules V-1..V-7 (the cutoff is inside the month, was read at least
-- observation_settle_hours later, belongs to a dedicated key, comes after the guard's collection
-- began, is the only one of its cutoff, and was not read in the future of the database's clock or
-- of the moment it was written down) and ignores an observation that fails one of them, as if it
-- had not been registered. Check them before registering. `key_scope_attested` must be `true`: a
-- figure that does not cover a dedicated key is not accepted at all.
--
-- TIMES. cutoff_at and observed_at must each carry an explicit UTC offset (`+09:00`, `Z`): a time
-- without one would be read in the session's time zone, and a figure "read at 09:00" could silently
-- become a different instant. observed_at is when you READ the provider's figure, and it cannot be
-- later than the database's own clock: the script refuses a future observed_at and writes nothing
-- (a row the guard would ignore would also use up its cutoff for good: one row per month and
-- cutoff). Read the figure first, then register it; do not enter the time you expect to have read it.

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
\if :{?month} \else
  \echo 'missing -v month=<YYYY-MM, the Asia/Seoul month of cutoff_at>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v month'; END $$;
\endif
\if :{?purpose} \else
  \echo 'missing -v purpose=<BASELINE or RECONCILIATION>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v purpose'; END $$;
\endif
\if :{?cutoff_at} \else
  \echo 'missing -v cutoff_at=<timestamp with offset>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v cutoff_at'; END $$;
\endif
\if :{?external_spend_usd} \else
  \echo 'missing -v external_spend_usd=<USD>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v external_spend_usd'; END $$;
\endif
\if :{?observed_at} \else
  \echo 'missing -v observed_at=<when the provider view was read>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v observed_at'; END $$;
\endif
\if :{?provider_view} \else
  \echo 'missing -v provider_view=<which provider usage view was read>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v provider_view'; END $$;
\endif
\if :{?scope_description} \else
  \echo 'missing -v scope_description=<every key/project summed>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v scope_description'; END $$;
\endif
\if :{?evidence_ref} \else
  \echo 'missing -v evidence_ref=<where the evidence is kept>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v evidence_ref'; END $$;
\endif
\if :{?source_note} \else
  \echo 'missing -v source_note=<who read it, and anything a reviewer should know>'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v source_note'; END $$;
\endif
\if :{?key_scope_attested} \else
  \echo 'missing -v key_scope_attested=true'
  DO $$ BEGIN RAISE EXCEPTION 'missing -v key_scope_attested'; END $$;
\endif

BEGIN;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true) \gset

-- The times, checked as text before they are cast: an offset must be written out.
-- (a time of day, then the offset: "2026-10-05" ends in -05, which is a day, not an offset)
SELECT :'cutoff_at' ~ '[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)? ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$' AS cutoff_has_offset,
       :'observed_at' ~ '[0-9]:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)? ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$' AS observed_has_offset \gset
\if :cutoff_has_offset \else
  \echo 'cutoff_at must carry an explicit UTC offset, e.g. 2026-11-15T00:00:00+09:00'
  DO $$ BEGIN RAISE EXCEPTION 'cutoff_at has no UTC offset'; END $$;
\endif
\if :observed_has_offset \else
  \echo 'observed_at must carry an explicit UTC offset, e.g. 2026-11-16T09:00:00+09:00'
  DO $$ BEGIN RAISE EXCEPTION 'observed_at has no UTC offset'; END $$;
\endif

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
END
$check$;

-- observed_at is a claim of when the figure was read: it cannot be later than the database's now,
-- which is also the entered_at this row is about to get (now() is the transaction's start). The
-- guard applies the same two rules when it reads the row (V-6, V-7); refusing here keeps a row it
-- would ignore from being written, and from using up its cutoff.
SELECT :'observed_at'::timestamptz > now() AS observed_in_future \gset
\if :observed_in_future
  \echo 'observed_at is later than the database clock: register the observation after the figure has been read'
  DO $$ BEGIN RAISE EXCEPTION 'observed_at is in the future'; END $$;
\endif

INSERT INTO public.llm_budget_observations
  (observation_id, month, purpose, cutoff_at, external_spend_usd, observed_at, provider_view,
   scope_description, evidence_ref, source_note, key_scope_attested)
VALUES
  (md5(random()::text || clock_timestamp()::text), :'month', :'purpose', :'cutoff_at'::timestamptz,
   :'external_spend_usd'::numeric, :'observed_at'::timestamptz, :'provider_view',
   :'scope_description', :'evidence_ref', :'source_note', :'key_scope_attested'::boolean)
RETURNING observation_id, month, purpose, cutoff_at, external_spend_usd;

COMMIT;
