# Operating PostgreSQL: roles, grants, marker (M11-5-10)

Four reviewed SQL scripts that put the Conversation store's database in the state ADR-016
§10.10 demands before the application may run against it in `production`. They are **text for
the A-6 approval**: nothing in this repository runs them, and none was run against the operating
cluster (port 5433). They were exercised on a throwaway cluster by
`tests_app/test_postgres_production_guard.py` and
`tests_app/test_postgres_existing_database_takeover.py`.

| Step | Script | Run as | When |
|---|---|---|---|
| 0 | `00_inspect.sql` | a **superuser**, **read-only** | first, on every target; mandatory for a database that already exists |
| 1 | `01_provision.sql` | a PostgreSQL **superuser**, connected to the target database | before Alembic; `-v dry_run=yes` first |
| — | `alembic upgrade head` | the **owner** (migrator) role | after step 1 |
| 2 | `02_grants.sql` | the **owner** role | after Alembic |
| 3 | `03_verify.sql` | owner or superuser, **read-only** | after step 2, and after any later change |

Two roles, never one: the **owner** role runs Alembic, owns the five tables and `alembic_version`,
and is used only for migration; the **runtime** role is what `DASK_DATABASE_URL` in `dask.env`
names. The service refuses to start in `production` if it connects as anything else
(`verify_production_runtime`, below).

## Variables (all four are required; a script stops without one)

| Variable | Meaning |
|---|---|
| `db` | the target database. The script refuses a connection to any other database, and `postgres`, `template0`, `template1` |
| `expected_port` | the port the approval record names. The script refuses a server that answers on another port (over a socket this check is skipped and the database name is the check) |
| `migrator` | the owner role. Lowercase `[a-z0-9_]`, not `postgres`, not `pg_*` |
| `runtime` | the runtime role. Same rules, and different from `migrator` |
| `dev_role` | optional, `03_verify.sql` only: a role (a developer's) that must **not** be able to `CONNECT` |
| `dry_run` | optional, `01` only. `yes` runs every check and statement and then **rolls back** (same code path as the real run) |
| `legacy_owner` | optional value, `00` and `01`. A **third** role (neither owner nor runtime) that currently owns the database / `public` / tables — the "new dedicated runtime role" alternative below. Never altered; used together with `adopt_runtime_ownership=yes` |
| `adopt_runtime_ownership` | optional, `01` only. `yes` moves a database / schema `public` / Conversation tables that the runtime role **owns** to the owner role (see "Existing database") |
| `accept_existing_role_changes` | optional, `01` only. `yes` acknowledges that an **existing** role loses attributes or memberships — roles are cluster-wide |
| `accept_other_roles_lose_access` | optional, `01` only. `yes` acknowledges that another non-superuser role is connected to this database now and loses `CONNECT` |

All four switches default to `no` and accept only `yes`/`no`. Each acknowledges one named effect and
nothing else.

The marker value is not a variable. Script 01 sets `dask.environment = 'production'` and cannot
set anything else, so this procedure cannot label a database `local` or `test`.

## Procedure (every command is for review; the values come from the A-6 approval record)

1. **Identify the target and inspect it, read-only**: run `00_inspect.sql` (same variables, as a
   superuser) and compare section 1 with the approval record (database, port). Read sections 2–8
   against "Existing database" below. Anything that is not the five Conversation tables, or a revision
   other than absent/`0001`/`0002`: stop and escalate. Script 01 repeats these refusals.
2. **Back up** and prove the backup restores (readiness §9.2, §10 step 2).
3. **Step 1** — first the dry run, with the same switches you intend to use, and read what it says:

   ```bash
   psql … -v dry_run=yes [switches] -f deploy/postgres/01_provision.sql   # nothing changes
   ```

   then the real run:

   ```bash
   psql -X -v ON_ERROR_STOP=1 -v db=dask -v expected_port=5433 \
        -v migrator=dask_migrator -v runtime=dask_app \
        -h 127.0.0.1 -p 5433 -U <superuser> -d dask -f deploy/postgres/01_provision.sql
   ```

   It creates the roles (login, no password, no `SUPERUSER`/`CREATEDB`/`CREATEROLE`/
   `REPLICATION`/`BYPASSRLS`), moves what the runtime role owns to the owner role **only if told to**,
   closes the database and `public` to `PUBLIC`, lets the owner role create in `public`, lets the
   runtime role only look, and sets the marker — in one transaction. It refuses a database already
   marked something other than `production`, a database holding other tables, objects either role
   owns that it does not move, default privileges, a role-level `role` setting, and (without the
   matching switch) every effect listed under "Existing database".
4. **Passwords**, interactively, never in a script, a history or a ticket: in `psql`, the
   `\password` meta-command for each role. (Peer authentication over a local socket for the
   runtime role, with the Linux `dask` service account, avoids a password in `dask.env`
   altogether; it needs a `pg_hba.conf` line and a unit that can reach the socket. Neither is
   verified here: readiness §6.1 option D.)
5. **Migrate** as the owner role, URL typed hidden, never in `dask.env` (readiness §10 step 3):
   `read -rs DASK_DATABASE_URL && export DASK_DATABASE_URL`, then
   `.venv/bin/alembic -c alembic.ini upgrade head`, then `unset DASK_DATABASE_URL`.
6. **Step 2**, as the owner role:

   ```bash
   psql -X -v ON_ERROR_STOP=1 -v db=dask -v expected_port=5433 \
        -v migrator=dask_migrator -v runtime=dask_app \
        -h 127.0.0.1 -p 5433 -U dask_migrator -d dask -f deploy/postgres/02_grants.sql
   ```

   It refuses a run by another role, a revision other than `0002`, and tables the owner role does
   not own. It first removes every table privilege the runtime role has in `public`, then grants
   `SELECT, INSERT, UPDATE, DELETE` on the five tables and `SELECT` on `alembic_version` — so a
   re-run also repairs an over-granted role.
7. **Step 3**, read-only; it lists every problem and fails if there is one:

   ```bash
   psql -X -v ON_ERROR_STOP=1 -v db=dask -v expected_port=5433 \
        -v migrator=dask_migrator -v runtime=dask_app [-v dev_role=<developer role>] \
        -h 127.0.0.1 -p 5433 -U dask_migrator -d dask -f deploy/postgres/03_verify.sql
   ```

   What it cannot show: a superuser can always `CONNECT`, and `pg_hba.conf` is not in the catalog.
   Read `pg_hba.conf` by hand (who may reach `db` from where) as part of the approval.
8. **Hand-off.** None of the above starts, restarts or reconfigures `dask.service`, edits
   `dask.env`, or switches the store. Activation is the separate, approved step in
   [`../postgres-activation-readiness.md`](../postgres-activation-readiness.md) §12.

## Existing database (e.g. `dask` owned by `dask_app`)

The operating database is reported to exist and to be owned by the role that is meant to become the
**runtime** role (`dask_app`); the owner role (`dask_migrator`) does not exist yet. The first
version of `01` stopped there ("the runtime role owns the database") and left a hand-run
`ALTER DATABASE … OWNER TO` as the only advice, which would still have left schema `public` and any
Conversation tables with the old owner — and the application guard refuses a runtime role that owns
any of them. This is the designed procedure.

**Where `01` stops, in this order** (each message names the fix; none of them changes anything):

| # | Stops when | What to do |
|---|---|---|
| 1 | wrong database name, wrong port (the server's own `port` setting), not a superuser, bad or equal role names | fix the command |
| 2 | the database is marked something other than `production` | somebody's test database: stop and escalate |
| 3 | `public` holds a relation that is not a Conversation table | another application's data: stop and escalate; never adopt it |
| 4 | either role owns another schema, a function, a type … in this database | not moved by this procedure; resolve by hand or stop |
| 5 | either role has `ALTER DEFAULT PRIVILEGES`, or a role-level `role`/`session_authorization` setting | remove it first |
| 5b | the database, `public` or a table is owned by **another non-superuser role** that is not named | name it: `-v legacy_owner=<role>` (Option B below) — the script never guesses who the old owner is |
| 6 | the runtime role (or the named `legacy_owner`) owns the **database**, **schema `public`** or **Conversation tables** | `-v adopt_runtime_ownership=yes` (below) |
| 7 | an existing role has `SUPERUSER`/`CREATEDB`/`CREATEROLE`/`REPLICATION`/`BYPASSRLS`, or the runtime role is a member of other roles | `-v accept_existing_role_changes=yes` (below) |
| 8 | another non-superuser role is connected to this database now | `-v accept_other_roles_lose_access=yes` (below) |

**What `adopt_runtime_ownership=yes` does** (in the same transaction as everything else, after the
owner role exists): `ALTER DATABASE … OWNER TO <owner>`, `ALTER SCHEMA public OWNER TO <owner>`, and
`ALTER TABLE public.<t> OWNER TO <owner>` for each Conversation table that the runtime role owns
(indexes and sequences follow). Then it **checks, inside the transaction, that the runtime role owns
nothing in this database and not the database itself**; if it does, the whole transaction is
aborted. Data is not touched. `ALTER … OWNER` carries the old owner's own privileges to the new
owner; `01` then revokes everything from `PUBLIC`, the owner and the runtime role on the database
and `public` and grants exactly what is needed, and `02` does the same for the tables, so no direct
privilege of the old arrangement survives. It never uses `REASSIGN OWNED` or `DROP OWNED`: both act on
**every** database of the cluster.

**Roles are cluster-wide — what the role changes can disturb** (`00_inspect.sql` section 5 and the
"where the two roles own objects" table show where a role is used):

| Change | Reaches | Effect |
|---|---|---|
| `ALTER ROLE … NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS` on an existing role | **every** database and service that logs in as that role | a service that creates databases/roles, replicates, or bypasses row security with `dask_app` stops working. The script does it only to a role that has the attribute **and** only after `accept_existing_role_changes=yes`; the error names each loss and each other database where the role owns or is granted anything |
| `REVOKE <group> FROM <runtime>` | everything that relied on the membership, cluster-wide | same switch; the revoked memberships are listed |
| `REVOKE ALL ON DATABASE … FROM PUBLIC` | every role that connected through PUBLIC's default `CONNECT` | other applications and developers lose access to **this** database. Active non-superuser sessions block the script until `accept_other_roles_lose_access=yes`; roles that are not connected now are invisible to it, so inventory the clients and read `pg_hba.conf` first |
| `ALTER DATABASE/SCHEMA/TABLE … OWNER TO` | this database only | the old owner loses owner rights; objects it owns in **other** databases are not touched (tested) |
| `ALTER DATABASE … SET dask.environment = 'production'` | this database only | a `local`/`test` process is refused here from then on |

Not changed by any script: role passwords and `pg_hba.conf`; role-level settings; the role's
`LOGIN`, connection limit and validity; objects in other databases.

**Checklist for an existing database** (before the real `01`):

1. `00_inspect.sql` read; target equals the approval record.
2. Section 4: only Conversation tables (or none). Section 2/3: who owns what, and the direct privileges
   that exist (they are revoked and re-granted by `01`/`02`, not preserved).
3. Section 5: the roles' attributes and memberships, and every other database where they are used. If a
   role is used by another service, **use a new runtime role name instead** of changing `dask_app`.
4. Section 6: who is connected; contact them first.
5. A backup exists and its restore was rehearsed (readiness §9.2) — `ALTER … OWNER` is not destructive,
   but the procedure is the point at which a wrong target would show.
6. `-v dry_run=yes` with the intended switches succeeds and says what it will do.
7. After the real run: passwords, `alembic upgrade head` as the owner role (a no-op if the schema is
   already at `0002`), `02`, `03` (all must pass), and the `pg_hba.conf` read.

If an existing runtime role must keep `CREATEDB` or similar for another service, the procedure cannot
make it a runtime role of this store: the application guard refuses such a role at every start. Create
a different role for the store.

### Reuse `dask_app` or a dedicated runtime role? (decide after `00_inspect.sql` sections 5–6)

| | **A. Reuse `dask_app` as the runtime role** (default of this README) | **B. New dedicated runtime role; `dask_app` left as it is** |
|---|---|---|
| Command shape | `-v runtime=dask_app -v adopt_runtime_ownership=yes` (+ `accept_existing_role_changes` only if `dask_app` has extra attributes/memberships) | `-v runtime=<new role> -v legacy_owner=dask_app -v adopt_runtime_ownership=yes` |
| Effect on `dask_app` | cluster-wide: attributes and memberships may be taken away; it loses ownership here | **none**: never altered; it loses ownership of and `CONNECT` to this database only |
| Other services using `dask_app` | at risk if they rely on an attribute/membership that is dropped, or on this database | unaffected, except that they lose access to **this** database (acknowledged by `accept_other_roles_lose_access` while connected) |
| `dask.env` / clients | URL keeps the role name; its password must still be set again for the new arrangement | URL names the new role; a new password; every client of the old role must be repointed |
| Failure to roll back | recreate attributes/memberships by hand (`01` lists them in its error / NOTICE) | drop the new roles; ownership returns by an `ALTER … OWNER` the operator runs |
| When to choose | `00_inspect.sql` shows `dask_app` is used by nothing else, has no extra attributes, and no other database depends on it | anything else: another database or service uses `dask_app`, it has `CREATEDB`/`CREATEROLE`/memberships, or the approval wants no change to an existing role |
| Verified | `test_a_database_owned_by_the_runtime_role_is_moved_to_the_owner_role_and_then_served` | `test_a_new_runtime_role_takes_over_from_a_legacy_owner_that_is_left_untouched` |

Option B is the safer default when in doubt: it changes no existing role. Its cost is operational (a new
credential and repointing clients), not a safety cost. The legacy role is not locked out of the cluster; it
simply has no way into this database any more, and `03_verify.sql` fails if it still holds a direct privilege
on it.

## Direct privileges: what is checked and what is not

`02_grants.sql` removes every table privilege from `PUBLIC` and from the runtime role before granting
the list; `01` does the same on the database and on `public`. Grants to **any other** role are not removed
by either script (they may belong to another service). `00_inspect.sql` prints every ACL; `03_verify.sql`
fails on a direct privilege — on the database, `public`, a table or a single **column** — held by a role
other than the object's owner, the owner role and the runtime role, and on any column-level grant to
`PUBLIC`. Decide each one by hand, then revoke it as the grantor.

## What the application checks again at every production start

Scripts run once; the service checks every time (all read-only, all before the instance lock and
before start-up recovery writes anything):

1. `DASK_ENVIRONMENT` is set explicitly and the URL names this host (loopback address, or one
   normalized absolute local socket directory with an empty authority — no comma, no `..`, **not
   under `/tmp`, `/var/tmp` or `/dev/shm`**: any local user could create the socket there and answer as
   the database), one role
   and one database, and carries no libpq parameter beyond `host`, `port`, `sslmode`, `passfile`
   (`service`, `options`, `user`, `dbname`, `target_session_attrs` … are refused: each can change where
   or as whom the connection is made) (`Settings`, also run by `ExecStartPre` preflight; since M11-4 S11 the preflight does open one
   short read-only connection with the runtime role when the monthly budget guard is on, to run checks 2-4 below
   through the service's own code, and it records nothing);
2. the database's own `dask.environment` marker is `production` — a `local`/`test` process cannot
   use this database and a `production` process cannot use a `test`/`local`/unmarked one
   (`verify_database_environment`);
3. the schema is exactly revision `0002` with the expected catalog structure (`verify_schema_revision`);
4. the server reports the database name and its own `port` setting equal to the URL's (the authority's,
   else `port=`, else 5432 — a socket connection is covered too; over TCP also a loopback address),
   and the **session** role is the user the URL names and equals `current_user` (a login switched with
   `options=-c role=…` is refused), and that role is the runtime role: not a superuser, no `CREATEDB`/`CREATEROLE`/
   `REPLICATION`/`BYPASSRLS`, owns nothing (no relation, schema, database, function, type …) and is not a member of an owner, is in none of the
   data-wide or file/program predefined roles, cannot `CREATE` in `public` or the database, holds
   DML on the five tables and `SELECT` only on `alembic_version`, and none of `TRUNCATE`,
   `REFERENCES`, `TRIGGER` anywhere (`verify_production_runtime`).

`ExecStartPre` preflight additionally checks the socket directory on the host (`conversation database
socket`): resolved through symlinks, it must exist, not be under a shared writable location, be owned by
root or `postgres`, not be world-writable, and have no world-writable ancestor without the sticky bit.
The service account does not need to own anything there; it only needs to reach the socket.

A refusal is a start-up failure: nothing falls back to the in-process store, and the message names
checks and tables, never the URL, role, host or database.

## Limits

- The marker and the checks above prove that the database is internally consistent and marked
  `production` by someone entitled to mark it. Nothing in the application can know which
  database is "the" operating one; the approval record and `pg_hba.conf` carry that.
- A tunnel that ends on loopback of another host and keeps the port number is not detected. Environment
  variables of the service process that libpq honours (`PGHOSTADDR`, `PGSERVICE`, `PGOPTIONS` …) are not
  URL parameters: a redirected TCP connection is caught by the server-side address/port/database checks,
  a switched role by the session check; keep them out of the unit's environment anyway.
- Column-level grants, default privileges and function `EXECUTE` are not inspected.
- A later Alembic revision that adds a table must add it to `02_grants.sql` **and** to the
  catalog check (`postgres_schema`); the guard then refuses a runtime role that lacks it. The
  grant list is pinned to the code by `test_the_grant_script_lists_exactly_the_tables_the_code_requires`.
- `downgrade` and `stamp` are not part of this procedure (migrations/README.md).


## Usage ledger additions (M11-3, ADR-022 Proposed) and budget guard (M11-4, ADR-023 Proposed) — neither approved for the operating database

Revision `0003` adds `llm_usage_ledger`, `llm_price_versions` and `fx_rate_versions`. `02_grants.sql` gives the
runtime role `SELECT, INSERT` on the ledger and `SELECT` on the other two (never `UPDATE`, `DELETE` or `TRUNCATE`);
`03_verify.sql` checks the same, including column-level grants and the six append-only triggers; the application
guard (`verify_production_runtime`) refuses a runtime role that holds one privilege too many on them. The scripts
now require exactly revision `0004`.

Revision `0004` (M11-4) adds `llm_budget_epochs`, `llm_budget_reservations` and `llm_budget_observations`, six attestation
columns on `llm_price_versions` and four response-verification columns on `llm_usage_ledger`. `02_grants.sql` gives the runtime
role `SELECT, INSERT` on the epochs and the reservations (the guard writes them while serving) and `SELECT` on the observations
(the owner role registers them); the new columns need no grant of their own, and a column-level privilege on any of them is
refused by `03_verify.sql` and by the application guard. `00_inspect.sql` and `01_provision.sql` know the three names.

`04_register_price.sql`, `05_register_fx_rate.sql` and `06_register_budget_observation.sql` are **not** provisioning steps: the owner role runs them
when an official price or monthly exchange rate is to be registered (`-v source_url=https://…` is required; a
CORRECTION also takes `-v supersedes_price_id=… -v correction_reason=…`). They append one row and never change
one. Nothing is seeded; an unregistered price leaves a call counted as unknown spend.

`04_register_price.sql` can also attest the assumptions the budget guard's reservation rests on (`-v assumption_set=…
-v service_tier_policy=… -v dedicated_key_attested=true -v regional_processing=… -v evidence_urls='https://…|https://…'
-v assumption_checked_at=…`): all six or none, and a model whose price row carries none is *unverified*. `06_register_budget_observation.sql`
registers the provider's own usage figure up to a cutoff (a checkpoint); it does not judge the figure — the guard applies ADR-023's rules
V-1…V-7 and ignores an observation that fails one — but it refuses the *times* the guard would ignore: an `observed_at` later than the
database clock, and a `cutoff_at` or `observed_at` without an explicit UTC offset. Both run as the owner role only.
