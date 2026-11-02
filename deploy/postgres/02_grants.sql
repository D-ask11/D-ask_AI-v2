-- D-ask Conversation store — operating database provisioning, step 2 of 3 (M11-5-10).
--
-- WHO     the OWNER role (the one that ran `alembic upgrade head`) — not a superuser. The
--         tables are the owner's, so the owner grants; no stronger role is needed here.
-- WHEN    after `alembic upgrade head` reached the revision this release supports.
-- WHAT    gives the runtime role exactly (ADR-016 §10.10 item 3, §11.3; ADR-022 §3):
--           SELECT/INSERT/UPDATE/DELETE on the five Conversation tables,
--           SELECT/INSERT on the append-only usage ledger (llm_usage_ledger) and on the two
--           tables the budget guard writes at run time (llm_budget_epochs, llm_budget_reservations),
--           SELECT on the price and exchange-rate tables and on the external observations
--           (llm_budget_observations) — all written by the owner role only — and on alembic_version.
--         Nothing else: no UPDATE/DELETE/TRUNCATE on the ledger, no REFERENCES, TRIGGER,
--         no sequences, no default privileges. A later revision that adds a table must add
--         it here (tests_app/test_postgres_production_guard.py pins the lists to the code).
--
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> \
--        -v migrator=<owner role> -v runtime=<runtime role> \
--        -h 127.0.0.1 -p <port> -U <owner role> -d <database> -f 02_grants.sql
--
-- Re-runnable. It first removes every table privilege the runtime role holds in
-- schema public, then grants the list below, so it also repairs an over-granted role.

\set ON_ERROR_STOP on
\set VERBOSITY terse

\if :{?db} \else \echo 'missing -v db=<database>' \quit \endif
\if :{?expected_port} \else \echo 'missing -v expected_port=<port>' \quit \endif
\if :{?migrator} \else \echo 'missing -v migrator=<owner role>' \quit \endif
\if :{?runtime} \else \echo 'missing -v runtime=<runtime role>' \quit \endif

BEGIN;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true) \gset

DO $check$
DECLARE
  missing text;
  foreign_owner text;
  revision text;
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
  SELECT string_agg(t, ', ') INTO missing
    FROM unnest(ARRAY['conversations', 'messages', 'turns', 'citation_snapshots',
                      'structured_result_snapshots', 'llm_usage_ledger', 'llm_price_versions',
                      'fx_rate_versions', 'llm_budget_epochs', 'llm_budget_reservations',
                      'llm_budget_observations', 'alembic_version']) AS t
   WHERE to_regclass('public.' || t) IS NULL;
  IF missing IS NOT NULL THEN
    RAISE EXCEPTION 'tables missing (run alembic upgrade head first): %', missing;
  END IF;
  SELECT string_agg(t, ', ') INTO foreign_owner
    FROM unnest(ARRAY['conversations', 'messages', 'turns', 'citation_snapshots',
                      'structured_result_snapshots', 'llm_usage_ledger', 'llm_price_versions',
                      'fx_rate_versions', 'llm_budget_epochs', 'llm_budget_reservations',
                      'llm_budget_observations', 'alembic_version']) AS t
   WHERE pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid = to_regclass('public.' || t)))
         <> current_user;
  IF foreign_owner IS NOT NULL THEN
    RAISE EXCEPTION 'tables not owned by the owner role: %', foreign_owner;
  END IF;
  SELECT version_num INTO revision FROM public.alembic_version;
  IF revision IS DISTINCT FROM '0004' THEN
    RAISE EXCEPTION 'schema revision is not 0004; this release supports exactly 0004';
  END IF;
END
$check$;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, :"runtime";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, :"runtime";

GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE
  public.conversations,
  public.messages,
  public.turns,
  public.citation_snapshots,
  public.structured_result_snapshots
TO :"runtime";
GRANT SELECT, INSERT ON TABLE
  public.llm_usage_ledger,
  public.llm_budget_epochs,
  public.llm_budget_reservations
TO :"runtime";
GRANT SELECT ON TABLE
  public.llm_price_versions,
  public.fx_rate_versions,
  public.llm_budget_observations
TO :"runtime";
GRANT SELECT ON TABLE public.alembic_version TO :"runtime";

COMMIT;

\echo 'step 2 done: run 03_verify.sql'
