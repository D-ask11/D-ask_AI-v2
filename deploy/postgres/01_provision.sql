-- D-ask Conversation store — operating database provisioning, step 1 of 3 (M11-5-10).
--
-- WHO     a PostgreSQL superuser, connected to the TARGET database (not `postgres`).
-- WHEN    before `alembic upgrade head`, and only after reading the output of
--         `00_inspect.sql` for this database. Re-runnable: every step is idempotent.
-- WHAT    creates the two roles, closes the database to everyone else, gives the owner role
--         the right to create the schema and nothing more, marks the database `production`
--         (ADR-016 §10.10 items 1-3) and — only when told to — moves a database that the
--         runtime role currently OWNS to the owner role.
-- NEVER   run this against a database you have not named in the approval record (A-6).
--
--   psql -X -v ON_ERROR_STOP=1 \
--        -v db=<database> -v expected_port=<port> \
--        -v migrator=<owner role> -v runtime=<runtime role> \
--        [-v dry_run=yes] [-v adopt_runtime_ownership=yes] [-v legacy_owner=<old owner role>] \
--        [-v accept_existing_role_changes=yes] [-v accept_other_roles_lose_access=yes] \
--        -h 127.0.0.1 -p <port> -U <superuser> -d <database> -f 01_provision.sql
--
-- SWITCHES (all default `no`; each one acknowledges a specific effect and nothing else)
--
--   dry_run=yes                   runs every statement and every check in the transaction and
--                                 then ROLLS BACK. This is the "what would happen" run: the
--                                 same code path as the real one, so it cannot disagree with it.
--   adopt_runtime_ownership=yes   the runtime role owns the database, schema `public` or the
--                                 Conversation tables (an existing `dask_app`-owned database).
--                                 They are moved to the owner role in this transaction. Without
--                                 the switch the script stops at the first of them.
--   legacy_owner=<role>           (value, not a switch) a THIRD role, neither the owner nor the runtime
--                                 role, owns the database, schema `public` or the Conversation tables
--                                 — e.g. the runtime role is a NEW dedicated role and the old
--                                 `dask_app` is to be left alone. What it owns is moved the same way
--                                 (needs adopt_runtime_ownership=yes too); the legacy role itself is
--                                 never altered, and ends up owning nothing in this database and with
--                                 no CONNECT to it. Without this variable a database owned by any
--                                 non-superuser role other than the two stops the script.
--   accept_existing_role_changes=yes
--                                 a role named here already exists with more than the target
--                                 attributes (SUPERUSER, CREATEDB, CREATEROLE, REPLICATION,
--                                 BYPASSRLS) or the runtime role is a member of other roles.
--                                 Roles are CLUSTER-WIDE: dropping an attribute or a membership
--                                 affects every database and service that uses that role.
--                                 00_inspect.sql lists where the role is used; the changes are
--                                 listed again in this script's error when the switch is missing.
--   accept_other_roles_lose_access=yes
--                                 another non-superuser role has a session in this database right
--                                 now. Revoking PUBLIC's CONNECT ends that role's ability to
--                                 (re)connect. Superusers are unaffected.
--
-- What it refuses whatever the switches say: a database or `public` holding anything that is not
-- a Conversation table, objects the runtime role would still own after the move, default
-- privileges set by either role, a marker other than `production`, a wrong database name or port.
-- It never uses REASSIGN OWNED or DROP OWNED (both reach every database of the cluster).
--
-- No password appears here or in the output. Set them afterwards, interactively (psql's
-- password meta-command, once per role).
--
-- The marker value is a literal on purpose: this script cannot label a database as anything
-- but `production`.

\set ON_ERROR_STOP on
\set VERBOSITY terse

\if :{?db} \else \echo 'missing -v db=<database>' \quit \endif
\if :{?expected_port} \else \echo 'missing -v expected_port=<port>' \quit \endif
\if :{?migrator} \else \echo 'missing -v migrator=<owner role>' \quit \endif
\if :{?runtime} \else \echo 'missing -v runtime=<runtime role>' \quit \endif
\if :{?dry_run} \else \set dry_run no \endif
\if :{?adopt_runtime_ownership} \else \set adopt_runtime_ownership no \endif
\if :{?legacy_owner} \else \set legacy_owner '' \endif
\if :{?accept_existing_role_changes} \else \set accept_existing_role_changes no \endif
\if :{?accept_other_roles_lose_access} \else \set accept_other_roles_lose_access no \endif

BEGIN;

SELECT set_config('dask_prov.db', :'db', true),
       set_config('dask_prov.port', :'expected_port', true),
       set_config('dask_prov.migrator', :'migrator', true),
       set_config('dask_prov.runtime', :'runtime', true),
       set_config('dask_prov.dry_run', :'dry_run', true),
       set_config('dask_prov.adopt', :'adopt_runtime_ownership', true),
       set_config('dask_prov.legacy', :'legacy_owner', true),
       set_config('dask_prov.accept_roles', :'accept_existing_role_changes', true),
       set_config('dask_prov.accept_access', :'accept_other_roles_lose_access', true) \gset

DO $check$
DECLARE
  want_db       text := current_setting('dask_prov.db');
  want_port     text := current_setting('dask_prov.port');
  migrator      text := current_setting('dask_prov.migrator');
  runtime       text := current_setting('dask_prov.runtime');
  adopt         boolean;
  accept_roles  boolean;
  accept_access boolean;
  db_oid        oid;
  runtime_oid   oid;
  migrator_oid  oid;
  legacy        text := current_setting('dask_prov.legacy');
  legacy_oid    oid;
  old_owners    oid[];
  foreign_owner text;
  declared      text;
  stray         text;
  owned         text;
  changes       text[] := ARRAY[]::text[];
  elsewhere     text;
  others        text;
  r             record;
BEGIN
  FOREACH declared IN ARRAY ARRAY['dask_prov.dry_run', 'dask_prov.adopt',
                                  'dask_prov.accept_roles', 'dask_prov.accept_access'] LOOP
    IF current_setting(declared) NOT IN ('yes', 'no') THEN
      RAISE EXCEPTION 'switches are yes or no';
    END IF;
  END LOOP;
  adopt := current_setting('dask_prov.adopt') = 'yes';
  accept_roles := current_setting('dask_prov.accept_roles') = 'yes';
  accept_access := current_setting('dask_prov.accept_access') = 'yes';

  IF current_database() <> want_db THEN
    RAISE EXCEPTION 'connected database is not the one named by -v db';
  END IF;
  IF want_db IN ('postgres', 'template0', 'template1') THEN
    RAISE EXCEPTION 'refusing a system database';
  END IF;
  -- The server's own port setting, which a socket connection has too; the old check on
  -- inet_server_port() was skipped over a socket.
  IF current_setting('port') <> want_port THEN
    RAISE EXCEPTION 'the server answers on a different port than -v expected_port';
  END IF;
  IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
    RAISE EXCEPTION 'run this step as a superuser';
  END IF;
  IF migrator = runtime THEN
    RAISE EXCEPTION 'the owner role and the runtime role must be two different roles';
  END IF;
  IF migrator !~ '^[a-z_][a-z0-9_]*$' OR runtime !~ '^[a-z_][a-z0-9_]*$' THEN
    RAISE EXCEPTION 'role names must be lowercase [a-z0-9_]';
  END IF;
  IF migrator ~ '^(pg_|postgres$)' OR runtime ~ '^(pg_|postgres$)' THEN
    RAISE EXCEPTION 'role names must not be PostgreSQL system names';
  END IF;

  SELECT oid INTO db_oid FROM pg_database WHERE datname = current_database();
  SELECT oid INTO runtime_oid FROM pg_roles WHERE rolname = runtime;
  SELECT oid INTO migrator_oid FROM pg_roles WHERE rolname = migrator;

  -- A legacy owner is a third, existing, non-superuser role. It is not altered by this script.
  IF legacy <> '' THEN
    IF legacy !~ '^[a-z_][a-z0-9_]*$' OR legacy ~ '^(pg_|postgres$)' THEN
      RAISE EXCEPTION 'legacy_owner must be a lowercase [a-z0-9_] role name that is not a PostgreSQL system name';
    END IF;
    IF legacy IN (migrator, runtime) THEN
      RAISE EXCEPTION 'legacy_owner must be neither the owner role nor the runtime role (for the runtime role, use adopt_runtime_ownership alone)';
    END IF;
    SELECT oid INTO legacy_oid FROM pg_roles WHERE rolname = legacy;
    IF legacy_oid IS NULL THEN
      RAISE EXCEPTION 'legacy_owner names a role that does not exist';
    END IF;
    IF (SELECT rolsuper FROM pg_roles WHERE oid = legacy_oid) THEN
      RAISE EXCEPTION 'legacy_owner is a superuser; objects it owns need no move (a superuser-owned database is normal)';
    END IF;
  END IF;
  old_owners := array_remove(ARRAY[runtime_oid, legacy_oid], NULL);

  -- Anyone else who owns the database, schema public or a Conversation table stays a DDL-capable
  -- owner behind the runtime role's back. Not guessed at: the operator names it (legacy_owner).
  SELECT string_agg(DISTINCT pg_get_userbyid(x.owner_oid), ', ') INTO foreign_owner
    FROM (SELECT datdba AS owner_oid FROM pg_database WHERE oid = db_oid
          UNION ALL SELECT nspowner FROM pg_namespace WHERE nspname = 'public'
          UNION ALL SELECT c.relowner FROM pg_class c
                     WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r') x
   WHERE x.owner_oid <> ALL (array_remove(ARRAY[runtime_oid, migrator_oid, legacy_oid], NULL))
     AND NOT (SELECT rolsuper FROM pg_roles WHERE oid = x.owner_oid);
  IF foreign_owner IS NOT NULL THEN
    RAISE EXCEPTION 'the database, schema public or a Conversation table is owned by another role (%); name it with -v legacy_owner=<role> (with adopt_runtime_ownership=yes) or resolve it first', foreign_owner;
  END IF;

  -- A database marked anything but production is somebody's test or developer database.
  SELECT substr(s, length('dask.environment') + 2) INTO declared
    FROM pg_db_role_setting ds, unnest(ds.setconfig) AS s
   WHERE ds.setrole = 0 AND ds.setdatabase = db_oid AND s LIKE 'dask.environment=%';
  IF declared IS NOT NULL AND declared <> 'production' THEN
    RAISE EXCEPTION 'the database already carries a dask.environment marker that is not production';
  END IF;

  -- Only the Conversation tables (and Alembic's) may exist; anything else is another
  -- application's data, which this procedure must not adopt. Ownership does not matter
  -- here: foreign data owned by the runtime role is exactly the case to stop on.
  SELECT string_agg(c.relname, ', ' ORDER BY c.relname) INTO stray
    FROM pg_class c
   WHERE c.relnamespace = 'public'::regnamespace
     AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
     AND c.relname NOT IN ('alembic_version', 'conversations', 'messages', 'turns',
                           'citation_snapshots', 'structured_result_snapshots',
                           'llm_usage_ledger', 'llm_price_versions', 'fx_rate_versions',
                           'llm_budget_epochs', 'llm_budget_reservations',
                           'llm_budget_observations')
     AND NOT EXISTS (SELECT 1 FROM pg_depend d
                      WHERE d.objid = c.oid AND d.deptype IN ('i', 'a'));  -- own indexes/sequences
  IF stray IS NOT NULL THEN
    RAISE EXCEPTION 'schema public holds objects that are not Conversation tables: %', stray;
  END IF;

  -- Other schemas, functions, types ... of this database that either role owns would survive the
  -- move below; they are not ours to move. (The five tables, `public` and the database itself are
  -- moved when adopt=yes and are checked again after the move.)
  SELECT string_agg(pg_describe_object(d.classid, d.objid, d.objsubid), ', ') INTO owned
    FROM pg_shdepend d
   WHERE d.refclassid = 'pg_authid'::regclass
     AND d.refobjid = ANY (array_append(old_owners, migrator_oid))
     AND d.deptype = 'o'
     AND d.dbid = db_oid
     AND d.classid NOT IN ('pg_class'::regclass, 'pg_namespace'::regclass)
     -- Revision 0003's append-only trigger function is part of the schema: the owner role owns it, and
     -- a database whose runtime/legacy role ran the migration has it moved below (checked again after).
     AND NOT (d.classid = 'pg_proc'::regclass
              AND coalesce(d.objid = to_regprocedure('public.dask_forbid_modify()')::oid, false));
  IF owned IS NOT NULL THEN
    RAISE EXCEPTION 'the roles own objects this procedure does not move: %', owned;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_namespace n
              WHERE n.nspname NOT IN ('public', 'information_schema')
                AND n.nspname !~ '^pg_'
                AND n.nspowner = ANY (array_append(old_owners, migrator_oid))) THEN
    RAISE EXCEPTION 'the roles own a schema other than public';
  END IF;

  -- Default privileges set by either role would hand out rights on every object it creates.
  IF EXISTS (SELECT 1 FROM pg_default_acl WHERE defaclrole = ANY (array_append(old_owners, migrator_oid))) THEN
    RAISE EXCEPTION 'ALTER DEFAULT PRIVILEGES is in force for one of the roles in this database; clear it first';
  END IF;

  -- A role-level `role` / `session_authorization` default would make a login as one role act as
  -- another; the application guard refuses such a session, and so does this script.
  IF EXISTS (SELECT 1 FROM pg_db_role_setting ds, unnest(ds.setconfig) AS c
              WHERE ds.setrole IN (runtime_oid, migrator_oid)
                AND c ~* '^(role|session_authorization)=') THEN
    RAISE EXCEPTION 'ALTER ROLE ... SET role/session_authorization is set for one of the roles; remove it first';
  END IF;

  -- Ownership that exists today.
  IF (SELECT datdba FROM pg_database WHERE oid = db_oid) = ANY (old_owners) AND NOT adopt THEN
    RAISE EXCEPTION 'the runtime role (or the legacy owner) owns the database; see deploy/postgres/README.md (existing database), then -v adopt_runtime_ownership=yes';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'public' AND nspowner = ANY (old_owners)) AND NOT adopt THEN
    RAISE EXCEPTION 'the runtime role (or the legacy owner) owns schema public; see deploy/postgres/README.md, then -v adopt_runtime_ownership=yes';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_class c
              WHERE c.relnamespace = 'public'::regnamespace AND c.relowner = ANY (old_owners)) AND NOT adopt THEN
    RAISE EXCEPTION 'the runtime role (or the legacy owner) owns Conversation tables; see deploy/postgres/README.md, then -v adopt_runtime_ownership=yes';
  END IF;

  -- Existing roles: what ALTER ROLE / REVOKE below would take away. Roles are cluster-wide.
  FOR r IN SELECT * FROM pg_roles WHERE rolname IN (migrator, runtime) LOOP
    IF r.rolsuper THEN changes := array_append(changes, format('%s loses SUPERUSER', r.rolname)); END IF;
    IF r.rolcreatedb THEN changes := array_append(changes, format('%s loses CREATEDB', r.rolname)); END IF;
    IF r.rolcreaterole THEN changes := array_append(changes, format('%s loses CREATEROLE', r.rolname)); END IF;
    IF r.rolreplication THEN changes := array_append(changes, format('%s loses REPLICATION', r.rolname)); END IF;
    IF r.rolbypassrls THEN changes := array_append(changes, format('%s loses BYPASSRLS', r.rolname)); END IF;
  END LOOP;
  FOR r IN SELECT pg_get_userbyid(m.roleid) AS granted FROM pg_auth_members m
            WHERE m.member = runtime_oid LOOP
    changes := array_append(changes, format('%s loses membership in %s', runtime, r.granted));
  END LOOP;
  IF cardinality(changes) > 0 THEN
    SELECT string_agg(DISTINCT coalesce(db.datname, '(cluster-wide objects)'), ', ') INTO elsewhere
      FROM pg_shdepend d LEFT JOIN pg_database db ON db.oid = d.dbid
     WHERE d.refclassid = 'pg_authid'::regclass
       AND d.refobjid IN (runtime_oid, migrator_oid)
       AND NOT (d.dbid = db_oid)
       AND NOT (d.dbid = 0 AND d.classid = 'pg_database'::regclass AND d.objid = db_oid);
    IF NOT accept_roles THEN
      RAISE EXCEPTION E'existing role(s) would lose attributes or memberships (cluster-wide): %. Also used in: %. Read 00_inspect.sql, then -v accept_existing_role_changes=yes',
        array_to_string(changes, '; '), coalesce(elsewhere, 'no other database');
    END IF;
    RAISE NOTICE 'accepted role changes: %; also used in: %', array_to_string(changes, '; '),
      coalesce(elsewhere, 'no other database');
  END IF;

  -- Who is connected right now through PUBLIC's CONNECT.
  SELECT string_agg(DISTINCT a.usename::text, ', ') INTO others
    FROM pg_stat_activity a
   WHERE a.datname = current_database() AND a.usename IS NOT NULL
     AND a.pid <> pg_backend_pid()
     AND a.usename NOT IN (migrator, runtime)
     AND NOT COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = a.usename), false);
  IF others IS NOT NULL AND NOT accept_access THEN
    RAISE EXCEPTION 'other roles are connected to this database and would lose CONNECT: %. Then -v accept_other_roles_lose_access=yes', others;
  END IF;
END
$check$;

-- 1. Roles. LOGIN, no password here, and none of the attributes that bypass a grant.
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS', :'migrator')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'migrator') \gexec
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS', :'runtime')
 WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'runtime') \gexec

-- Existing roles are brought to the same attributes (the check above made the operator
-- acknowledge what that takes away), and the runtime role may be a member of nothing.
ALTER ROLE :"migrator" NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE :"runtime"  NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

SELECT format('REVOKE %I FROM %I', pg_get_userbyid(m.roleid), :'runtime')
  FROM pg_auth_members m
 WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = :'runtime') \gexec

-- 2. Ownership. Only what the check above found the runtime role owning, and only to the
--    owner role: the database, schema public, and the Conversation tables (their indexes and
--    sequences follow the table). A no-op unless adopt_runtime_ownership=yes was needed.
SELECT format('ALTER DATABASE %I OWNER TO %I', :'db', :'migrator')
  FROM pg_database WHERE datname = :'db' AND pg_get_userbyid(datdba) IN (:'runtime', NULLIF(:'legacy_owner', '')) \gexec
SELECT format('ALTER SCHEMA public OWNER TO %I', :'migrator')
  FROM pg_namespace WHERE nspname = 'public' AND pg_get_userbyid(nspowner) IN (:'runtime', NULLIF(:'legacy_owner', '')) \gexec
SELECT format('ALTER TABLE public.%I OWNER TO %I', c.relname, :'migrator')
  FROM pg_class c
 WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r'
   AND pg_get_userbyid(c.relowner) IN (:'runtime', NULLIF(:'legacy_owner', ''))
 ORDER BY c.relname \gexec
-- Revision 0003's trigger function (the migration ran as the legacy owner / runtime role in a taken-over database).
SELECT format('ALTER FUNCTION public.dask_forbid_modify() OWNER TO %I', :'migrator')
  FROM pg_proc
 WHERE oid = to_regprocedure('public.dask_forbid_modify()')
   AND pg_get_userbyid(proowner) IN (:'runtime', NULLIF(:'legacy_owner', '')) \gexec

-- Post-condition: neither the runtime role nor the legacy owner owns anything in this database or the
-- database itself.
-- If it does, the transaction is aborted and nothing above has happened.
DO $post$
DECLARE
  runtime_oid oid := (SELECT oid FROM pg_roles WHERE rolname = current_setting('dask_prov.runtime'));
  legacy_oid  oid := (SELECT oid FROM pg_roles WHERE rolname = NULLIF(current_setting('dask_prov.legacy'), ''));
  db_oid      oid := (SELECT oid FROM pg_database WHERE datname = current_database());
  left_over   text;
BEGIN
  SELECT string_agg(pg_describe_object(d.classid, d.objid, d.objsubid), ', ') INTO left_over
    FROM pg_shdepend d
   WHERE d.refclassid = 'pg_authid'::regclass AND d.refobjid IN (runtime_oid, legacy_oid) AND d.deptype = 'o'
     AND (d.dbid = db_oid
          OR (d.dbid = 0 AND d.classid = 'pg_database'::regclass AND d.objid = db_oid));
  IF left_over IS NOT NULL THEN
    RAISE EXCEPTION 'the runtime role or the legacy owner would still own: %', left_over;
  END IF;
END
$post$;

-- 3. The database: closed to PUBLIC (CONNECT, TEMPORARY, CREATE), open to the two roles for
--    CONNECT only. The roles are revoked first too, so a re-run also repairs a role that was
--    granted more directly (and the old owner's grants, which ALTER OWNER carried to the new one).
REVOKE ALL ON DATABASE :"db" FROM PUBLIC, :"migrator", :"runtime";
GRANT CONNECT ON DATABASE :"db" TO :"migrator", :"runtime";

-- 4. Schema public: nobody creates by default; the owner role may (it runs Alembic), the
--    runtime role may only look things up.
REVOKE ALL ON SCHEMA public FROM PUBLIC, :"migrator", :"runtime";
GRANT USAGE, CREATE ON SCHEMA public TO :"migrator";
GRANT USAGE ON SCHEMA public TO :"runtime";

-- 5. The marker (ADR-016 §10.10 item 1). Read back by 03_verify.sql.
ALTER DATABASE :"db" SET dask.environment = 'production';

\if :dry_run
  ROLLBACK;
  \echo 'dry run: every check and statement succeeded and was rolled back; nothing changed'
\else
  COMMIT;
  \echo 'step 1 done: set both role passwords interactively (psql: the password meta-command), then run alembic as the owner role'
\endif
