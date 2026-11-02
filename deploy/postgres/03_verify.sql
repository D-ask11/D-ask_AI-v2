-- D-ask Conversation store — operating database provisioning, step 3 of 3 (M11-5-10).
--
-- WHO     any role that may connect (the owner role or a superuser). READ-ONLY.
-- WHEN    after 02_grants.sql; and again after any change to roles, grants or pg_hba.
-- WHAT    proves, from the catalog, the state the application's start-up guard
--         (`verify_production_runtime`) will demand, so a mistake is found by the
--         operator and not by a failed start. It reports every problem, then fails.
--
--   psql -X -v ON_ERROR_STOP=1 -v db=<database> -v expected_port=<port> \
--        -v migrator=<owner role> -v runtime=<runtime role> [-v dev_role=<role>] \
--        -h 127.0.0.1 -p <port> -U <role> -d <database> -f 03_verify.sql
--
-- `-v dev_role=` (optional) additionally requires that this role cannot CONNECT; a
-- superuser always can, which no grant changes.

\set ON_ERROR_STOP on
\set VERBOSITY terse

\if :{?db} \else \echo 'missing -v db=<database>' \quit \endif
\if :{?expected_port} \else \echo 'missing -v expected_port=<port>' \quit \endif
\if :{?migrator} \else \echo 'missing -v migrator=<owner role>' \quit \endif
\if :{?runtime} \else \echo 'missing -v runtime=<runtime role>' \quit \endif
\if :{?dev_role} \else \set dev_role '' \endif

BEGIN READ ONLY;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true),
       set_config('dask_prov.runtime', :'runtime', true),
       set_config('dask_prov.dev_role', :'dev_role', true) \gset

DO $verify$
DECLARE
  want_db   text := current_setting('dask_prov.db');
  migrator  text := current_setting('dask_prov.migrator');
  runtime   text := current_setting('dask_prov.runtime');
  dev_role  text := current_setting('dask_prov.dev_role');
  tables    text[] := ARRAY['conversations', 'messages', 'turns', 'citation_snapshots',
                            'structured_result_snapshots'];
  -- SELECT, INSERT: the usage ledger and the two tables the budget guard writes at run time
  ledger    text[] := ARRAY['llm_usage_ledger', 'llm_budget_epochs', 'llm_budget_reservations'];
  -- SELECT: written by the owner role only
  readonly  text[] := ARRAY['llm_price_versions', 'fx_rate_versions', 'llm_budget_observations'];
  t         text;
  p         text;
  marker    text;
  problems  text[] := ARRAY[]::text[];
  r         record;
BEGIN
  IF current_database() <> want_db THEN
    RAISE EXCEPTION 'connected database is not the one named by -v db';
  END IF;
  IF current_setting('port') <> current_setting('dask_prov.port') THEN
    RAISE EXCEPTION 'the server answers on a different port than -v expected_port';
  END IF;

  -- Marker: the database-wide setting, exactly `production`.
  SELECT substr(s, length('dask.environment') + 2) INTO marker
    FROM pg_db_role_setting ds, unnest(ds.setconfig) AS s
   WHERE ds.setrole = 0
     AND ds.setdatabase = (SELECT oid FROM pg_database WHERE datname = current_database())
     AND s LIKE 'dask.environment=%';
  IF marker IS DISTINCT FROM 'production' THEN
    problems := array_append(problems, ('the database-wide dask.environment marker is not production')::text);
  END IF;

  -- Roles exist, differ, and carry no bypassing attribute.
  FOR r IN SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolreplication,
                  rolbypassrls, rolcanlogin
             FROM pg_roles WHERE rolname IN (migrator, runtime) LOOP
    IF r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls THEN
      problems := array_append(problems, (format('role %s has SUPERUSER/CREATEDB/CREATEROLE/REPLICATION/BYPASSRLS', r.rolname))::text);
    END IF;
    IF NOT r.rolcanlogin THEN
      problems := array_append(problems, (format('role %s cannot log in', r.rolname))::text);
    END IF;
  END LOOP;
  IF (SELECT count(*) FROM pg_roles WHERE rolname IN (migrator, runtime)) <> 2 THEN
    problems := array_append(problems, ('the owner role or the runtime role does not exist')::text);
  END IF;

  -- The runtime role is a member of nothing and owns nothing.
  IF EXISTS (SELECT 1 FROM pg_auth_members m
              WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = runtime)) THEN
    problems := array_append(problems, ('the runtime role is a member of another role')::text);
  END IF;
  IF pg_has_role(runtime, (SELECT datdba FROM pg_database WHERE datname = current_database()), 'MEMBER') THEN
    problems := array_append(problems, ('the runtime role is the database owner (or a member of it)')::text);
  END IF;
  IF pg_has_role(runtime, (SELECT nspowner FROM pg_namespace WHERE nspname = 'public'), 'MEMBER') THEN
    problems := array_append(problems, ('the runtime role owns schema public')::text);
  END IF;
  FOR r IN SELECT c.relname FROM pg_class c
            WHERE c.relnamespace = 'public'::regnamespace
              AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
              AND pg_has_role(runtime, c.relowner, 'MEMBER') LOOP
    problems := array_append(problems, (format('the runtime role owns %s', r.relname))::text);
  END LOOP;

  -- Nothing else in this database belongs to the runtime role (functions, types, other schemas),
  -- and no default privileges are in force for either role.
  FOR r IN SELECT pg_describe_object(d.classid, d.objid, d.objsubid) AS what
             FROM pg_shdepend d
            WHERE d.refclassid = 'pg_authid'::regclass AND d.deptype = 'o'
              AND d.refobjid = (SELECT oid FROM pg_roles WHERE rolname = runtime)
              AND d.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND d.classid NOT IN ('pg_class'::regclass, 'pg_namespace'::regclass) LOOP
    problems := array_append(problems, format('the runtime role owns %s', r.what)::text);
  END LOOP;
  IF EXISTS (SELECT 1 FROM pg_default_acl
              WHERE defaclrole IN (SELECT oid FROM pg_roles WHERE rolname IN (migrator, runtime))) THEN
    problems := array_append(problems, 'default privileges are in force for the owner or runtime role'::text);
  END IF;

  IF EXISTS (SELECT 1 FROM pg_db_role_setting ds, unnest(ds.setconfig) AS c
              WHERE ds.setrole IN (SELECT oid FROM pg_roles WHERE rolname IN (migrator, runtime))
                AND c ~* '^(role|session_authorization)=') THEN
    problems := array_append(problems, 'a role-level role/session_authorization setting exists for the owner or runtime role'::text);
  END IF;

  -- The owner role owns the tables (so the runtime role cannot be the one that altered them).
  FOREACH t IN ARRAY (tables || ledger || readonly || ARRAY['alembic_version']) LOOP
    IF to_regclass('public.' || t) IS NULL THEN
      problems := array_append(problems, (format('table %s is missing', t))::text);
    ELSIF pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid = to_regclass('public.' || t))) <> migrator THEN
      problems := array_append(problems, (format('table %s is not owned by the owner role', t))::text);
    END IF;
  END LOOP;

  -- Database and schema reach.
  IF NOT has_database_privilege(runtime, current_database(), 'CONNECT') THEN
    problems := array_append(problems, ('the runtime role cannot CONNECT')::text);
  END IF;
  IF has_database_privilege(runtime, current_database(), 'CREATE') THEN
    problems := array_append(problems, ('the runtime role can CREATE in the database')::text);
  END IF;
  IF has_database_privilege(runtime, current_database(), 'TEMPORARY')
     AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = runtime) THEN
    problems := array_append(problems, ('the runtime role can create temporary tables (PUBLIC still holds TEMPORARY)')::text);
  END IF;
  IF NOT has_schema_privilege(runtime, 'public', 'USAGE') THEN
    problems := array_append(problems, ('the runtime role has no USAGE on schema public')::text);
  END IF;
  IF has_schema_privilege(runtime, 'public', 'CREATE') THEN
    problems := array_append(problems, ('the runtime role can CREATE in schema public')::text);
  END IF;
  IF has_schema_privilege('public', 'public', 'CREATE') OR has_database_privilege('public', current_database(), 'CONNECT') THEN
    problems := array_append(problems, ('PUBLIC can still CREATE in schema public or CONNECT to the database')::text);
  END IF;
  IF dev_role <> '' THEN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = dev_role) THEN
      problems := array_append(problems, ('the -v dev_role role does not exist')::text);
    ELSIF has_database_privilege(dev_role, current_database(), 'CONNECT') THEN
      problems := array_append(problems, ('the -v dev_role role can CONNECT')::text);
    END IF;
  END IF;

  -- Direct privileges granted to any role other than the owner and the runtime role (PUBLIC is
  -- checked above): on the database, on schema public and on the eleven tables. The owner of an object
  -- always appears in its own ACL and is not a finding. A leftover grant to the previous owner
  -- (or to another service) is exactly what `00_inspect.sql` shows and this check turns into a failure.
  FOR r IN
    SELECT 'the database' AS what, pg_get_userbyid(a.grantee) AS grantee
      FROM pg_database d, aclexplode(d.datacl) a
     WHERE d.datname = current_database() AND a.grantee <> 0 AND a.grantee <> d.datdba
       AND a.grantee NOT IN (SELECT oid FROM pg_roles WHERE rolname IN (migrator, runtime))
    UNION ALL
    SELECT 'schema public', pg_get_userbyid(a.grantee)
      FROM pg_namespace n, aclexplode(n.nspacl) a
     WHERE n.nspname = 'public' AND a.grantee <> 0 AND a.grantee <> n.nspowner
       AND a.grantee NOT IN (SELECT oid FROM pg_roles WHERE rolname IN (migrator, runtime))
    UNION ALL
    SELECT 'table ' || c.relname, pg_get_userbyid(a.grantee)
      FROM pg_class c, aclexplode(c.relacl) a
     WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
       AND a.grantee <> 0 AND a.grantee <> c.relowner
       AND a.grantee NOT IN (SELECT oid FROM pg_roles WHERE rolname IN (migrator, runtime))
  LOOP
    problems := array_append(problems, format('%s grants a privilege directly to role %s', r.what, r.grantee)::text);
  END LOOP;
  -- Column-level grants: none are expected at all (the runtime role's table-level DML covers every
  -- column), so any entry whose grantee is not the table's owner or the owner role is a finding —
  -- PUBLIC and the runtime role included. 02 clears them for those two; anyone else's stay visible.
  FOR r IN
    SELECT 'table ' || c.relname || ' (column ' || t.attname || ')' AS what,
           CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END AS grantee
      FROM pg_attribute t
      JOIN pg_class c ON c.oid = t.attrelid, aclexplode(t.attacl) a
     WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
       AND t.attnum > 0 AND NOT t.attisdropped AND t.attacl IS NOT NULL
       AND a.grantee <> c.relowner
       AND a.grantee <> COALESCE((SELECT oid FROM pg_roles WHERE rolname = migrator), 0)
  LOOP
    problems := array_append(problems, format('%s grants a privilege directly to role %s', r.what, r.grantee)::text);
  END LOOP;

  -- Table privileges: exactly the list, nothing more.
  FOREACH t IN ARRAY tables LOOP
    FOREACH p IN ARRAY ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE'] LOOP
      IF NOT has_table_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime lacks %s on %s', p, t))::text);
      END IF;
    END LOOP;
    FOREACH p IN ARRAY ARRAY['TRUNCATE', 'REFERENCES', 'TRIGGER'] LOOP
      IF has_table_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime holds %s on %s', p, t))::text);
      END IF;
    END LOOP;
  END LOOP;
  -- Append-only ledger: read and insert, never change or empty it. Column-level grants count:
  -- has_table_privilege does not see them, has_any_column_privilege does.
  FOREACH t IN ARRAY ledger LOOP
    FOREACH p IN ARRAY ARRAY['SELECT', 'INSERT'] LOOP
      IF NOT has_table_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime lacks %s on %s', p, t))::text);
      END IF;
    END LOOP;
    FOREACH p IN ARRAY ARRAY['UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER'] LOOP
      IF has_table_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime holds %s on %s', p, t))::text);
      END IF;
    END LOOP;
    FOREACH p IN ARRAY ARRAY['UPDATE', 'REFERENCES'] LOOP
      IF has_any_column_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime holds %s on a column of %s', p, t))::text);
      END IF;
    END LOOP;
  END LOOP;
  -- Registered prices and rates: read only for the runtime role (the owner role writes them).
  FOREACH t IN ARRAY readonly LOOP
    IF NOT has_table_privilege(runtime, 'public.' || t, 'SELECT') THEN
      problems := array_append(problems, (format('runtime lacks SELECT on %s', t))::text);
    END IF;
    FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER'] LOOP
      IF has_table_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime holds %s on %s', p, t))::text);
      END IF;
    END LOOP;
    FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE', 'REFERENCES'] LOOP
      IF has_any_column_privilege(runtime, 'public.' || t, p) THEN
        problems := array_append(problems, (format('runtime holds %s on a column of %s', p, t))::text);
      END IF;
    END LOOP;
  END LOOP;
  -- The immutability triggers must be present and enabled for every session role.
  FOREACH t IN ARRAY (ledger || readonly) LOOP
    IF (SELECT count(*) FROM pg_trigger g
         WHERE g.tgrelid = to_regclass('public.' || t) AND NOT g.tgisinternal
           AND g.tgenabled = 'O' AND g.tgfoid = to_regproc('public.dask_forbid_modify')) <> 2 THEN
      problems := array_append(problems, (format('table %s lacks its two enabled append-only triggers', t))::text);
    END IF;
  END LOOP;
  IF NOT has_table_privilege(runtime, 'public.alembic_version', 'SELECT') THEN
    problems := array_append(problems, ('runtime lacks SELECT on alembic_version')::text);
  END IF;
  FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER'] LOOP
    IF has_table_privilege(runtime, 'public.alembic_version', p) THEN
      problems := array_append(problems, (format('runtime holds %s on alembic_version', p))::text);
    END IF;
  END LOOP;

  -- Schema: the revision this release supports, exactly.
  IF (SELECT count(*) FROM public.alembic_version) <> 1
     OR (SELECT version_num FROM public.alembic_version) <> '0004' THEN
    problems := array_append(problems, ('alembic_version is not exactly 0004')::text);
  END IF;

  IF cardinality(problems) > 0 THEN
    RAISE EXCEPTION E'provisioning is not as required:\n  - %', array_to_string(problems, E'\n  - ');
  END IF;
END
$verify$;

ROLLBACK;

\echo 'verified: marker, roles, ownership, privileges and revision are as required'
