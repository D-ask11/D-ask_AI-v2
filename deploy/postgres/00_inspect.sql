-- D-ask Conversation store — operating database provisioning, step 0 (M11-5-10): look first.
--
-- WHO     a superuser (some catalog views show other roles' sessions only to one).
-- WHEN    before 01_provision.sql, on every target, and always when the database already exists.
-- WHAT    READ-ONLY. Prints what 01_provision.sql would meet and what it could disturb:
--         who owns the database, schema `public` and every relation; every direct privilege on
--         them; the two roles' attributes, memberships and settings; where else in the cluster
--         the two roles own objects or hold privileges (roles are cluster-wide); who is
--         connected to this database now; default privileges. It changes nothing and takes no
--         lock; it prints role and object names, never a password or a row of data.
--
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> \
--        -v migrator=<owner role> -v runtime=<runtime role> [-v legacy_owner=<old owner role>] \
--        -h 127.0.0.1 -p <port> -U <superuser> -d <database> -f 00_inspect.sql
--
-- Read the output against the checklist in deploy/postgres/README.md ("Existing database").
-- `pg_hba.conf` is not in the catalog and is not shown: read it by hand.

\set ON_ERROR_STOP on
\set VERBOSITY terse
\pset null '(none)'
\pset border 1

\if :{?db} \else \echo 'missing -v db=<database>' \quit \endif
\if :{?expected_port} \else \echo 'missing -v expected_port=<port>' \quit \endif
\if :{?migrator} \else \echo 'missing -v migrator=<owner role>' \quit \endif
\if :{?runtime} \else \echo 'missing -v runtime=<runtime role>' \quit \endif
\if :{?legacy_owner} \else \set legacy_owner '' \endif

BEGIN READ ONLY;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true) \gset

DO $target$
BEGIN
  IF current_database() <> current_setting('dask_prov.db') THEN
    RAISE EXCEPTION 'connected database is not the one named by -v db';
  END IF;
  IF current_setting('port') <> current_setting('dask_prov.port') THEN
    RAISE EXCEPTION 'the server answers on a different port than -v expected_port';
  END IF;
END
$target$;

\echo
\echo '== 1. Target (must equal the approval record)'
SELECT current_database() AS database, current_setting('port') AS port,
       current_setting('server_version') AS version,
       (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) AS running_as_superuser;

\echo
\echo '== 2. Database: owner, marker, direct privileges (NULL acl = defaults: PUBLIC may CONNECT and create TEMP tables)'
SELECT pg_get_userbyid(d.datdba) AS owner, d.datacl::text AS acl,
       (SELECT substr(s, length('dask.environment') + 2)
          FROM pg_db_role_setting ds, unnest(ds.setconfig) AS s
         WHERE ds.setrole = 0 AND ds.setdatabase = d.oid AND s LIKE 'dask.environment=%') AS marker
  FROM pg_database d WHERE d.datname = current_database();

\echo
\echo '== 3. Schemas of this database (owner, direct privileges)'
SELECT n.nspname AS schema, pg_get_userbyid(n.nspowner) AS owner, n.nspacl::text AS acl
  FROM pg_namespace n WHERE n.nspname NOT LIKE 'pg\_%' AND n.nspname <> 'information_schema'
 ORDER BY 1;

\echo
\echo '== 4. Relations in public (owner, direct privileges). Anything not marked expected stops 01_provision.sql'
SELECT c.relname AS relation, c.relkind AS kind, pg_get_userbyid(c.relowner) AS owner,
       c.relacl::text AS acl,
       c.relname IN ('alembic_version', 'conversations', 'messages', 'turns',
                     'citation_snapshots', 'structured_result_snapshots',
                     'llm_usage_ledger', 'llm_price_versions', 'fx_rate_versions',
                     'llm_budget_epochs', 'llm_budget_reservations',
                     'llm_budget_observations') AS expected
  FROM pg_class c
 WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
 ORDER BY 1;
-- The next two read tables that may not exist yet (an empty or unmigrated database): the existence
-- is decided first, so that the statement is not even parsed when the table is missing.
SELECT to_regclass('public.alembic_version') IS NOT NULL AS has_version,
       to_regclass('public.conversations') IS NOT NULL AS has_conversations \gset
\if :has_version
  SELECT 'revision' AS what, coalesce(string_agg(version_num, ','), '(empty)') AS value FROM public.alembic_version;
\else
  \echo 'alembic_version: not present (not migrated)'
\endif
\if :has_conversations
  SELECT 'conversation rows' AS what, count(*)::text AS value FROM public.conversations;
\endif

\echo
\echo '== 5. The two roles (cluster-wide objects). A role that exists keeps what is listed unless 01 is told to take it away'
SELECT r.rolname AS role, r.rolcanlogin AS login, r.rolsuper AS super, r.rolcreatedb AS createdb,
       r.rolcreaterole AS createrole, r.rolreplication AS replication, r.rolbypassrls AS bypassrls,
       r.rolconnlimit AS conn_limit, r.rolvaliduntil AS valid_until
  FROM pg_roles r WHERE r.rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')) ORDER BY 1;
SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'migrator') AS owner_role_exists,
       EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'runtime') AS runtime_role_exists;

\echo
\echo '-- memberships: the two roles as member (they would lose these) and as group (members inherit the role)'
SELECT pg_get_userbyid(m.member) AS member, pg_get_userbyid(m.roleid) AS member_of, m.admin_option
  FROM pg_auth_members m
 WHERE m.member IN (SELECT oid FROM pg_roles WHERE rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')))
    OR m.roleid IN (SELECT oid FROM pg_roles WHERE rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')))
 ORDER BY 1, 2;

\echo
\echo '-- role-level and role-in-database settings (ALTER ROLE ... SET); a "role" setting here is a red flag'
SELECT coalesce(pg_get_userbyid(s.setrole), '(all roles)') AS role,
       coalesce((SELECT datname FROM pg_database WHERE oid = s.setdatabase), '(all databases)') AS database,
       unnest(s.setconfig) AS setting_name_and_value
  FROM pg_db_role_setting s
 WHERE s.setrole IN (SELECT oid FROM pg_roles WHERE rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')));

\echo
\echo '-- where the two roles own objects (o) or hold privileges (a), per database; (cluster-wide) = databases, tablespaces'
SELECT pg_get_userbyid(d.refobjid) AS role,
       CASE WHEN d.dbid = 0 THEN '(cluster-wide)' ELSE coalesce(db.datname, d.dbid::text) END AS database,
       d.deptype AS kind, count(*) AS objects
  FROM pg_shdepend d LEFT JOIN pg_database db ON db.oid = d.dbid
 WHERE d.refclassid = 'pg_authid'::regclass
   AND d.refobjid IN (SELECT oid FROM pg_roles WHERE rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')))
 GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;

\echo
\echo '== 6. Who is connected to this database right now (revoking PUBLIC CONNECT affects non-superusers among them)'
SELECT a.usename AS role, a.application_name, count(*) AS sessions,
       COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = a.usename), false) AS superuser
  FROM pg_stat_activity a
 WHERE a.datname = current_database() AND a.pid <> pg_backend_pid()
 GROUP BY 1, 2, 4 ORDER BY 1, 2;

\echo
\echo '== 7. Default privileges in this database (01 stops if either role has any)'
SELECT pg_get_userbyid(a.defaclrole) AS for_role,
       coalesce(n.nspname, '(any schema)') AS schema, a.defaclobjtype AS object_kind, a.defaclacl::text AS acl
  FROM pg_default_acl a LEFT JOIN pg_namespace n ON n.oid = a.defaclnamespace
 ORDER BY 1, 2, 3;

\echo
\echo '== 8. Other objects either role owns in this database (functions, types, extra schemas ...); 01 stops on these'
SELECT pg_get_userbyid(d.refobjid) AS owner, pg_describe_object(d.classid, d.objid, d.objsubid) AS object
  FROM pg_shdepend d
 WHERE d.refclassid = 'pg_authid'::regclass AND d.deptype = 'o'
   AND d.refobjid IN (SELECT oid FROM pg_roles WHERE rolname IN (:'migrator', :'runtime', NULLIF(:'legacy_owner', '')))
   AND d.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
   AND d.classid NOT IN ('pg_class'::regclass, 'pg_namespace'::regclass)
 ORDER BY 1, 2;

ROLLBACK;
\echo
\echo 'inspected: nothing was changed. pg_hba.conf is not visible here; read it by hand.'
