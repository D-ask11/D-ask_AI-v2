# Database migrations (Alembic)

Schema for Conversation persistence — ADR-016 (Accepted, scoped). The repository
adapter (`dask.infrastructure.persistence.postgres_conversations`) is selectable
through `DASK_CONVERSATION_STORE=postgres` (M8-5) in `local`/`test` environments and, since
M11-5-10, in `production` under the extra conditions of ADR-016 §12 (A-6 is still Open). The service **checks** the migration revision *and the catalog structure* at
start-up and refuses to run unless both are exactly the supported ones; it never
applies a migration and never repairs a schema (read-only check; scope and limits in
ADR-016 §10.10). It also refuses a database that has not declared itself a
non-operating database for the process's environment — see "Marking a non-operating
database" below. Nothing has
been applied to the operating `dask` database.

## Rules

- The URL comes only from `DASK_DATABASE_URL` (SQLAlchemy form,
  `postgresql+psycopg://…`). Never put it in the repository, `alembic.ini`, a
  shell history you share, or a log.
- Revisions are explicit SQL. There is no ORM metadata, so `--autogenerate` is
  unsupported. `--sql` (offline) mode is refused.
- `downgrade` drops tables and **all their data**. Use it on a test database only.
- Do not run any command here against the operating `dask` database or the
  Docker PostgreSQL service without a separate approval.

## Revisions

| Revision | What it adds |
|---|---|
| `0001` | `conversations`, `messages`, `turns`, `citation_snapshots` |
| `0002` | the `STRUCTURED_ANSWER` result type (`ck_messages_result_type`) and `structured_result_snapshots` — ADR-016 §11 |
| `0003` | the usage ledger: append-only `llm_usage_ledger`, `llm_price_versions`, `fx_rate_versions` and the `dask_forbid_modify()` triggers — ADR-022 (Proposed). Nothing existing is altered and nothing is seeded |
| `0004` | the budget guard — ADR-023 (Proposed): append-only `llm_budget_epochs`, `llm_budget_reservations`, `llm_budget_observations`; six nullable attestation columns on `llm_price_versions`; four nullable response-verification columns on `llm_usage_ledger` (`response_model`, `service_tier`, `response_check`, `unverified_reasons`). Rows that exist before it keep every new column NULL — *never verified* — and no value is made up for them. The ledger's `usage_status` also gains a fourth word, `NOT_SENT` (the adapter refused a call before any request existed: it cost nothing), under the new constraint name `ck_llm_usage_ledger_usage_status_0004`; two indexes on `llm_budget_epochs` (`(started_at, epoch_id)` and a partial one of the epochs that break a run) let the guard read one epoch of the history instead of all of it (performance only); `downgrade` refuses while such a row exists. No row is updated, nothing is seeded |

The service requires the **exact** head revision: migrate first, then deploy. A release
built for `0004` refuses a `0003` database and the reverse (stop the service, back up, migrate, start the new release).
`alembic downgrade 0002` is refused while the ledger, a registered price or a rate holds a row — go forward only.
`alembic downgrade 0003` is refused while a budget epoch, reservation or observation exists, a price row carries an attestation,
or a ledger row carries a response verification; rows from before `0004` do not stop it and lose nothing.
The release in production at the time of writing is `e124beb`, which serves exactly `0002` (the production database's actual revision
was not checked; `0002` is a presumption). The way back to it is `0004 → 0003 → 0002`, and it closes at the **first** of: a registered
price or rate (a required activation step, so before the first start), a ledger row, a budget epoch (the first start of the new release),
a reservation, an observation or an attestation (M11-4, `tests_app/test_budget_rollback.py`, `deploy/README.md` "Rolling back"); after that
only a backup taken before the upgrade and the first price registration, or going forward, remains.
(Earlier: a release built for `0002` refuses a `0001` database and the reverse.) `alembic downgrade 0001` is
refused while any `STRUCTURED_ANSWER` message exists (it never deletes or re-labels a stored
answer); the data-dropping `downgrade base` remains a test-database tool.

## Operating database (ADR-016 A-6 — not approved, never run)

The sequence for applying `0001` and `0002` to the operating database (identify the target, back up,
`alembic upgrade head` as a separate owner role, verify, marker, privileges, hand-off) is drafted in
[`deploy/postgres-activation-readiness.md`](../deploy/postgres-activation-readiness.md) §10; the roles,
marker and grants are scripted in [`deploy/postgres/`](../deploy/postgres/README.md). A revision that
adds a table must also extend `02_grants.sql` (a test pins the list to the code). It is
text for review: nothing in this repository applies a migration to the operating `dask` database, and
the commands below are for databases you own. Rolling a release back past `0002` is constrained
(ADR-016 §11.5, readiness §4): `downgrade 0001` is refused while a structured answer exists.

## Install

```bash
uv sync --extra postgres
```

## Apply / revert (against a database you own)

```bash
export DASK_DATABASE_URL='postgresql+psycopg://USER@HOST:PORT/DBNAME'   # do not echo it
uv run --extra postgres alembic upgrade head
uv run --extra postgres alembic current
uv run --extra postgres alembic downgrade base    # test databases only
```

## Tests

`tests_app/test_postgres_migrations.py` (revisions 0001 and 0002) needs `DASK_TEST_DATABASE_URL` and is
skipped without it. It **drops the `public` schema** of that database, so the
database name must end in `_test` or the module refuses to run.

A throwaway PostgreSQL 14 cluster (no root, no Docker, nothing shared):

```bash
D=$(mktemp -d)                       # any empty directory you can delete afterwards
B=/usr/lib/postgresql/14/bin
$B/initdb -D "$D/data" -U pgtest --auth=trust --encoding=UTF8 --locale=C.UTF-8
$B/pg_ctl -D "$D/data" -o "-p 54390 -c listen_addresses=127.0.0.1 -c unix_socket_directories=''" \
  -l "$D/log" -w start
psql -h 127.0.0.1 -p 54390 -U pgtest -d postgres -c 'CREATE DATABASE dask_test'

export DASK_TEST_DATABASE_URL='postgresql+psycopg://pgtest@127.0.0.1:54390/dask_test'
uv run --extra postgres pytest tests_app/test_postgres_migrations.py -q

$B/pg_ctl -D "$D/data" -m fast stop && rm -rf "$D"
```

Pick a port that is free (`ss -ltn`); 5432 and 5433 belong to the existing services.

### Repository adapter tests (M8-4)

With the same `DASK_TEST_DATABASE_URL`:

```bash
# port contract on both stores + random differential test, and Postgres-only
# concurrency / row-lock / rollback / delete tests
uv run --extra postgres pytest tests_app/test_conversation_repository_contract.py \
  tests_app/test_postgres_conversation_repository.py -q

# the whole service/API suite with the Conversation store swapped to PostgreSQL
DASK_TEST_CONVERSATION_BACKEND=postgres uv run --extra postgres pytest tests_app -q
```

Both reset the `public` schema of the `*_test` database, so run them one at a time
against it.

### API integration tests (M8-5)

```bash
export DASK_TEST_DATABASE_URL='postgresql+psycopg://pgtest@127.0.0.1:54390/dask_test'
uv run --extra postgres pytest tests_app/test_postgres_api_integration.py \
  tests_app/test_postgres_crash_recovery.py tests_app/test_postgres_wiring_contracts.py -q
```

Run them one pytest process at a time against a given test database, and do not
cut the output with `| head`: the process keeps running after the pipe closes and
a second run would drop the schema under it.

Before any `DROP SCHEMA` the helpers identify the target
(`tests_app/pg_support.assert_disposable_target`): loopback host, a port other than
5432/5433, a name ending in `_test`, the server reporting the same database and
port as the URL (a tunnel to another cluster fails this), and no database named
`dask` in the cluster. The outage tests use a local TCP proxy in front of the test
cluster; they never stop a server.

### Marking a non-operating database (ADR-016 §10.10)

`DASK_CONVERSATION_STORE=postgres` needs `DASK_ENVIRONMENT` set **explicitly** to
`local`, `test` or (M11-5-10) `production`, and the database must carry a matching marker, set
once by whoever provisions it (the `production` marker only by `deploy/postgres/01_provision.sql`):

```sql
ALTER DATABASE dask_test SET dask.environment = 'test';    -- or 'local' for a developer database
```

An unmarked database — the operating one — makes the service stop at start-up after a
single `SELECT`. The marker is read from the database-wide setting; a role-level
(`ALTER ROLE … SET`) or session-level value is ignored on purpose. The test helpers
(`pg_support.reset_to_head`) set `'test'` on the disposable database after
`assert_disposable_target`. **Never** mark the operating database `local`/`test`; it carries `'production'`, set by
`deploy/postgres/01_provision.sql` when ADR-016 A-6 is carried out.

What the schema check covers (tables, columns, keys, foreign keys with `ON DELETE`,
check-constraint names, `search_path` resolution) and does not (CHECK expressions,
indexes, triggers, grants, rows) is listed in ADR-016 §10.10.
