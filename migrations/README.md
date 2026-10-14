# Database migrations (Alembic)

Schema for Conversation persistence — ADR-016 (Proposed). The repository adapter
(`dask.infrastructure.persistence.postgres_conversations`, M8-4) exists but nothing
is wired into the application (M8-5) and nothing has been applied to the operating
`dask` database.

## Rules

- The URL comes only from `DASK_DATABASE_URL` (SQLAlchemy form,
  `postgresql+psycopg://…`). Never put it in the repository, `alembic.ini`, a
  shell history you share, or a log.
- Revisions are explicit SQL. There is no ORM metadata, so `--autogenerate` is
  unsupported. `--sql` (offline) mode is refused.
- `downgrade` drops tables and **all their data**. Use it on a test database only.
- Do not run any command here against the operating `dask` database or the
  Docker PostgreSQL service without a separate approval.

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

`tests_app/test_postgres_migrations.py` needs `DASK_TEST_DATABASE_URL` and is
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
