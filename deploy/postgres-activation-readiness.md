# PostgreSQL Conversation store — activation readiness (M8-7-5)

A **review**, not an approval. ADR-016 A-6 (applying the store to the operating `dask`
database) is **Open** and stays blocked in code: `Settings.POSTGRES_ENVIRONMENTS ==
("local", "test")`. Nothing here touched the operating PostgreSQL (5433), the Docker
PostgreSQL (5432) or the running `dask.service`; everything below was exercised on a
throwaway cluster and, for systemd, in transient *user* units named `dask-m875-*`.

Canonical sources: `docs/adr/ADR-016-postgresql-conversation-persistence.md` (§10.2 settings,
§10.10 guards and DB-side measures), `docs/adr/ADR-017-conversation-turn-crash-recovery.md`
(§10.5 operator tool, §10.9 unknowns, §10.10 extra A-6 conditions), `deploy/README.md`
(runbook for one stranded turn), `migrations/README.md`. This file does not restate their
decisions; it records what was verified and what is left.

Status words: **MET** = verified on the disposable setup (test named); **OPEN** = needs an
action or decision before A-6; **BLOCKED** = cannot be closed without access or approval this
review does not have.

## 1. What was verified, and by which test

| Area | Result | Evidence |
|---|---|---|
| One worker, loopback, preflight first | MET | `test_postgres_deployment_readiness.py::test_the_unit_runs_exactly_one_worker_bound_to_loopback` |
| Restart on failure, exit 75 restarts, a refused start can never exhaust systemd's start limit | MET | `…::test_the_restart_contract_…`, `test_postgres_instance_lock.py::test_the_lock_lost_exit_is_a_failure_the_unit_restarts_on` |
| Stop timeout outlasts the longest request | MET | `…::test_the_stop_timeout_outlasts_the_longest_request` (120 s vs 60 s generation timeout) |
| Real systemd: clean stop releases the lock and is not restarted | MET | `…::test_systemd_a_clean_stop_…` |
| Real systemd: SIGKILL → restart → start-up recovery before the first answer → same `turn_id` completes | MET | `…::test_systemd_restarts_a_sigkilled_server_…` |
| Real systemd: lost lock → exit 75 (`Result=exit-code`) → restart | MET | `…::test_systemd_restarts_a_server_that_lost_its_lock_on_exit_status_75` |
| Real systemd: a second instance never listens, retries, and takes over when the first stops | MET | `…::test_systemd_a_second_instance_…` |
| Nothing listens before the lock is held and recovery is done | MET | `test_postgres_instance_lock.py::test_start_up_runs_in_the_order_…`, `test_postgres_crash_recovery_e2e.py` (health only after recovery) |
| Unreachable or silent database stops start-up; no fallback to memory | MET | `…::test_an_unreachable_database_…`, `…::test_a_database_that_accepts_but_never_answers_…` |
| Schema drift / missing marker stops start-up before locking or recovering; data preserved | MET | `…::test_a_drifted_database_stops_the_server_…` (3 drifts), `test_postgres_startup_safety.py` (66) |
| Failed migration leaves no partial schema; `upgrade head` twice is a no-op | MET | `test_postgres_migrations.py::test_a_failed_upgrade_leaves_no_partial_schema`, `…::test_upgrade_head_twice_is_a_no_op` |
| DML-only runtime role can serve, recover and run the operator tool, and cannot change schema, revision or marker | MET | `…::test_a_dml_only_role_can_serve_…` (SQLSTATE 42501 for 7 statements) |
| No credential, claim token, question or database address in any log (DEBUG level, recovery and lock-loss paths included) | MET | `…::test_no_log_line_of_a_server_carries_…` |
| Operator tool: dry run default, fingerprint, refused while a service runs, no HTTP route | MET | `test_admin_recover_turn.py`, `test_admin_recover_turn_ops.py`, `test_recover_turn_runbook.py` |
| Fail-closed on connection loss, last response delivered before exit (F-1) | MET | `test_postgres_connection_failure_e2e.py`, `test_serving_response_delivery.py` |
| In-process store unchanged when `DASK_CONVERSATION_STORE` is unset | MET | `test_postgres_startup_safety.py::test_the_default_start_up_is_in_process_…`, `test_postgres_restart_persistence.py` (memory vs postgres) |
| Settings names/defaults match ADR-016 §10.2; non-positive timeouts rejected; only `postgresql+psycopg://` accepted; URL never echoed | MET | `…::test_the_database_settings_…`, `…::test_a_nonsense_timeout_…`, `…::test_only_the_psycopg_direct_url_form_…` |

Defence in depth worth knowing: with the lock refusal removed, a second instance is still
stopped by the ownership check that follows every acquisition (`pg_locks` must show *this*
backend as holder) — the same check that makes a transaction-mode pooler fail loudly.

## 2. A-6 checklist

| # | Requirement | Status | Notes |
|---|---|---|---|
| 1 | **Direct PostgreSQL connection**: the operating URL must reach PostgreSQL itself, no PgBouncer/pooler in transaction mode | OPEN | Code refuses to start when the lock cannot be attributed to the connection (simulated in `test_postgres_instance_lock.py`); a **real** pooler was not available to test. Operator must confirm host/port of the operating DB and that nothing sits between |
| 2 | **Single instance**: one process per conversation database | MET in code, OPEN operationally | Lock + `--workers 1` verified. Operationally: nothing else may point at the operating DB — a development run with the operating URL would hold the lock and block the service (safe direction, but an outage). See #11 |
| 3 | **Rolling / blue-green**: the new release must not start before the old one has stopped | MET (documented here) | `systemctl restart` is stop-then-start, so the staged release in `deploy/README.md` never overlaps. Two live instances are refused by the lock; a unit left restarting **takes over** as soon as the lock frees (verified) — do not leave a spare unit enabled |
| 4 | **Database accounts**: runtime role DML-only, separate owner role for migrations, no `CONNECT` for dev/test roles | OPEN | Runtime role verified on the disposable cluster. On PostgreSQL ≤ 14 the default `public` schema lets any role `CREATE`: run `REVOKE CREATE ON SCHEMA public FROM PUBLIC` as part of provisioning. Roles and `pg_hba.conf` of the operating cluster are not inspected |
| 5 | **Environment marker of the operating DB** and the code change that lets `production` use the store | BLOCKED | Needs the A-6 approval. `deploy/README.md` says the operating database "must never be given" a marker; ADR-016 §10.10 item 1 says to set `production`. These disagree; A-6 must say which (see Findings) |
| 6 | **Server settings**: `tcp_keepalives_*`, `idle_session_timeout`, `max_connections` of the operating cluster | BLOCKED | Not inspectable without operating access. The lock connection sets its own `idle_session_timeout = 0` and statement timeout; pool 10 + lock 1 (+3 for the operator tool) is far below the default 100 |
| 7 | **Session advisory lock works on the operating DB** | BLOCKED | Verify read-only on a restored copy first (ADR-017 §10.10) |
| 8 | **Backup and restore** | OPEN | Rehearsed on a disposable cluster (§9): `pg_dump -Fc` → `pg_restore --single-transaction --exit-on-error` into a new empty database round-trips rows, schema and API behaviour, and the failure modes are fail-closed. Still missing for the operating database: a scheduled backup, an encryption-at-rest and retention decision for the dump files (row 14), who restores and when, and a rehearsal against a copy of the operating data. A restored older backup loses the exchanges made after it |
| 9 | **Schema migration procedure** | OPEN | Mechanics verified (explicit `alembic upgrade head`, atomic on failure, never run by the service; `downgrade` destroys data — test databases only). Missing: the operating sequence (backup → owner role → `upgrade head` → `alembic current` → start), who runs it, and the approval |
| 10 | **Incident runbook** | OPEN | Drafted in §3; needs on-call review. The single-turn procedure (R1) is in `deploy/README.md` |
| 11 | **Secrets and accounts** | BLOCKED | Production service runs as an ordinary developer account and its environment file is readable by that account's group (see Findings). A dedicated service user and a mode decision (`0640 root:<service-group>` in the README, `0600` in ADR-016 §10.10 item 5) are needed before a database password goes into that file |
| 12 | **Monitoring** | OPEN | No metrics. Minimum: journald alerts on the events in §3, `systemctl show dask -p NRestarts,Result,ExecMainStatus`, an external `/health` probe (it turns 500 when the lock is lost) |
| 13 | **Rollback plan** | OPEN | Drafted in §4; needs approval |
| 14 | **Retention of stored conversations** | OPEN | Questions and answers are stored, and the delete API removes them — but not from backups. A retention decision is needed before backups exist |
| 15 | **Preflight does not probe the database** | OPEN | `ExecStartPre` only loads settings. The service itself fails closed at start (verified), so this is a convenience, not a safety gap |
| 16 | **Start order with a local PostgreSQL** | OPEN | The unit has no `After=` for the database service. A start before PostgreSQL is up fails cleanly and is retried every `RestartSec` (verified shape), so it is noise, not a hazard |
| 17 | **Provisional timings** (check 5 s, timeout 5 s, grace 10 s, keepalive ≈ 25 s) | OPEN | Constants in `wiring.py`, never measured on a real network or database. ADR-017 §10.9 |

Nothing in this list is satisfied by this document; items 5, 6, 7 and 11 need access or a
decision that is not this review's to make.

## 3. Incident runbook (draft)

| Symptom | Likely cause | Action |
|---|---|---|
| Unit restarting every `RestartSec`, log `another process holds the conversation-store instance lock` | Another instance (a stray unit, a dev run, a not-yet-dead old process) holds the lock | Find the holder: the dry run of the operator tool prints `instance_lock_held_by_pid`. Stop the other process. The restarting unit takes over by itself |
| Unit restarts with exit status 75, journal has `instance lock lost` | The lock session ended: PostgreSQL restart/failover, network loss, a DBA killed the session | Expected and self-healing: start-up recovery fails the interrupted turns; clients retry the same `turn_id`. Repeated within minutes → look at the database host |
| Start fails with a store error naming a class and SQLSTATE | Database down, schema/revision mismatch, missing marker | Fix the database side; the service never migrates or repairs. Log lines never contain the URL |
| Clients get `409 TURN_IN_PROGRESS` for a long time on one `turn_id` | A turn stranded in a *live* process after a database fault (ADR-017 §10) | Restart the service (recovers all), or stop it and use the single-turn procedure in `deploy/README.md` |
| `/health` returns 500 | The process lost its lock and is about to exit (new requests are refused) | None; it exits and restarts. If it does not within ~30 s, `systemctl restart dask` |

Events to alert on (message text, JSON log): `conversation-store instance lock lost; refusing
requests and exiting` (CRITICAL), `orphaned PROCESSING turns failed at start-up` (WARNING,
carries counts), `system failure` / `unhandled error` bursts, and `NRestarts` increasing.

## 4. Rollback (draft)

- **Release**: switch `current` back and restart, as in `deploy/README.md`. The schema has one
  revision, so there is nothing to downgrade; never run `alembic downgrade` on a live database.
- **Store**: removing `DASK_CONVERSATION_STORE=postgres` returns to the in-process store. The
  stored conversations stay in the database, unreachable until the store is selected again.
- Never run a release older than ADR-017 against a database that has the store enabled: it has
  no lock and no start-up recovery, and stranded turns would stay `PROCESSING`.

## 5. Shutdown behaviour after the F-1 fix

When the instance lock is lost the process stops taking requests, waits for the requests
already running, and exits with status 75. Since M8-7-4-F1 a request counts as running until
the application has handed its server the last response message, **including the 500 built for
an exception nothing mapped** (before, that path released the count first and the process could
exit mid-response). The wait is still bounded by the 10 s grace period, so a request that never
ends cannot keep the process alive, and a client that has gone does not either (both verified
with real processes). What is **not** promised: that the bytes reached the client — the server's
transport buffer and the peer are outside the application. `ADR-017 §10.4` ("the last request
ends, at the latest 10 s later") stays accurate; it did not say which moment "ends" is.

## 6. Documentation consistency (M8-7-6)

| Topic | State |
|---|---|
| Environment file mode: `deploy/README.md` installs `0640 root:<service-group>`; ADR-016 §10.10 item 5 says root-owned `0600` | **Decision needed, not changed.** systemd reads `EnvironmentFile` as root, so `0600 root:root` works for the unit; `0640` is what the README's own commands need (preflight, corpus check and the stranded-turn tool are run as the service user and source the file). Either amend ADR-016 item 5 to `0640 root:<service-group>` or change the README commands to run through `sudo` as root. Left as is until A-6 |
| Marker of the operating database | Reworded in `deploy/README.md` to agree with ADR-016 §10.10 item 1: never a `local`/`test` marker; an explicit `production` marker matches no non-operating process |
| Pool and timeout variables | `deploy/dask.env.example` lists all six (commented, with defaults); names and defaults are tested against ADR-016 §10.2 |
| Pooler / direct connection | Stated in `deploy/dask.env.example` next to the URL, and in checklist #1 |
| Stale wording | `deploy/dask.env.example` said the block lasts "until the Crash Recovery decision (ADR-017)"; that decision is made, the block now waits for A-6 |
| A-6 prerequisites | ADR-017 §10.10 lists six; each maps to a checklist row (#1 pooler, #3 rolling, #4 roles, #6 server settings, #7 lock on the operating DB, #10 runbook), checked by a test |
| Stranded-turn procedure | `deploy/README.md` (8 steps) is a superset of ADR-017 §10.5 (4 steps); no disagreement |

## 7. Independent verification (CI)

Everything above was run on the development host, which has shown hardware faults (a stdlib-only
CPython stress test crashes there and returns wrong checksums; ADR-017 evidence is therefore
only as good as that machine). `.github/workflows/postgres-e2e.yml` repeats the verification on
a GitHub-hosted machine: Ubuntu 22.04 container (the distribution of the pinned `pdftotext`),
`uv sync --frozen`, a new PostgreSQL 14 cluster that exists only in the job, the whole
`tests_app` suite, and an artifact `tests-app-reports` (JUnit XML, pytest log, database logs)
kept for 30 days, also when the job fails.

**What decides the job.** `scripts/ci/compare_junit_baseline.py` compares the JUnit report with
`.github/ci/tests_app-known-failures.txt`. The job fails for (1) a failing test that is not in
that list, (2) a PostgreSQL test that was skipped for any reason other than "no reachable systemd
user manager", (3) pytest ending with anything but exit status 0 or 1 (a crash is not a result).
Known failures are not skipped, xfailed or deselected: they run, fail, and are listed in the
job summary. A listed test that now passes is reported as stale. No test added by the PostgreSQL
work may be listed (tested).

**The known failures (16).** All need files Git does not carry (`evaluation/chunked/pilot-v0.1/c0/
chunks`, retained raw sources). They are not provisioned by the job on purpose — fetching the
corpus depends on an external site — so provisioning them, not editing the list, is what would
remove them. The list was derived from a clean-checkout run on the development host and **the
first GitHub run has to confirm it**; a difference is a finding, not a reason to extend the list.
It first held 25: nine `defect` entries — eight `test_document_api` multipart 400 tests and one
`test_hybrid_runtime` upload — were stale test expectations, not a `python-multipart` version
issue (python-multipart is the locked 0.0.32). The tests expected a generic message although the
application returns its fixed upload message (`dask.api.upload`, since M5-3-5), and the hybrid test
uploaded without the administrator credential the upload endpoint has required since the same
change. They were fixed in the tests and their entries removed.

**What cannot run in the container, and why.**

| Tests | Reason | Where to run them |
|---|---|---|
| 4 × `test_systemd_*` (`test_postgres_deployment_readiness`) | need a systemd *user* manager; a container has none, so they skip with that reason (the one allowed skip) | on a Linux host with systemd: `uv run pytest tests_app/test_postgres_deployment_readiness.py -k systemd` with the variables below |
| real-model, real-provider and `DASK_SMOKE_*` tests | opt-in; need models or credentials the job does not have | their own runbooks |
| tests needing the `embedding` or `hwp-parser` extra, `.venv-stage1`, raw corpus sources | extras/artifacts not installed or provisioned | as above |

The two PostgreSQL-restart tests *do* run in CI: `scripts/ci/start_test_postgres.sh` exports
`DASK_TEST_PG_DATA` and `DASK_TEST_PG_CTL` (the command prefix that reaches `pg_ctl` as the user
who owns the cluster, because PostgreSQL refuses to run as root and the container does).

**Reproducing it by hand** (any Linux host with PostgreSQL 14 binaries; never against an operating
server — the script refuses ports 5432/5433, installed PostgreSQL locations and any directory that
is not new and empty):

```bash
uv sync --frozen --extra postgres --extra generation-openai
eval "$(scripts/ci/start_test_postgres.sh "$(mktemp -d)/data" 54390)"    # exports DASK_TEST_*
uv run --no-sync python -m pytest tests_app -q -p no:cacheprovider --junitxml=reports/junit.xml
uv run --no-sync python scripts/ci/compare_junit_baseline.py --junit reports/junit.xml \
  --baseline .github/ci/tests_app-known-failures.txt --must-run 'test_postgres_*' \
  --must-run 'test_admin_recover_turn*' --must-run test_recover_turn_runbook \
  --must-run test_serving_response_delivery --must-run test_conversation_repository_contract \
  --must-run test_conversation_store_config \
  --allowed-skip 'no reachable systemd user manager' --allowed-skip 'not representable in an HTTP header'
```

Stop the cluster afterwards with the `pg_ctl … stop` for the data directory you passed. On a host
where `DASK_TEST_PG_DATA` is left unset the two restart tests skip and the comparison fails them
as must-run skips — by design.

## 8. Not covered by this review

A real connection pooler; the operating cluster's configuration and roles; behaviour under
production load or a real network partition; the R1 tool against an operating database;
monitoring and backup tooling. All of these are listed above as OPEN or BLOCKED.

## 9. Backup/restore rehearsal and the owner partition (M8 final)

Evidence for checklist row 8 and for the "per-user access" item of M8. Both run on a disposable
cluster only (`tests_app/pg_support.assert_disposable_target` precedes every `pg_dump`/`pg_restore`;
the operating PostgreSQL (5433), the Docker PostgreSQL (5432) and `dask.service` were not addressed).
A rehearsal is not an approved procedure and does not change A-6.

### 9.1 Per-user access: what exists and what does not

There is **no authentication** in Phase 1 (`api-specification.md` §3.1, FR-C02, NFR-S02). What exists
is a logical owner partition: `X-Owner-Id` is a caller-supplied key, a mismatch is `403
CONVERSATION_FORBIDDEN`, and the list shows only the caller's partition. `test_postgres_owner_partition_restart`
pins that across a real server restart over HTTP (refused on detail, messages, chat, replay of the
owner's `turn_id` and delete; refusals write nothing and call no AI; nothing of the owner's text is in
a refusal). The same file pins the limit: whoever sends the owner's key *is* the owner
(`test_the_partition_is_a_header_value_and_not_an_identity`). That is a logical isolation level, not a
security boundary; a verified identity is the separate Auth milestone named by `api-specification.md` §10 A1.
Nothing here counts as "user access control" in the security sense.

### 9.2 What was rehearsed (`test_postgres_backup_restore`)

The invocation used, and the only one that passed every scenario:

```bash
pg_dump    -Fc --no-owner --no-privileges -f BACKUP -d SOURCE_DB
createdb   NEW_EMPTY_DB            # a new, empty database; never the live one
pg_restore --single-transaction --exit-on-error --no-owner --no-privileges -d NEW_EMPTY_DB BACKUP
psql -d NEW_EMPTY_DB -c "ALTER DATABASE NEW_EMPTY_DB SET dask.environment = '<this environment>'"   # operator step
```

| Scenario | Result | Test |
|---|---|---|
| Round trip: rows, schema (columns, constraints, indexes) and revision identical; the service serves the same API; the same `turn_id` replays without the AI; a different owner is still refused; the source is untouched by what happens to the copy | MET | `test_a_restored_copy_equals_its_source_and_serves_the_same_api` |
| A dump does not carry the `dask.environment` marker; a restored database is refused by the service until an operator marks it; a wrong marker (`production`, `local`, `staging`, empty) is refused | MET | same test; `test_a_restored_database_declares_its_environment_or_is_refused` |
| Garbage, empty, truncated and byte-flipped archives, and a plain-SQL script: `pg_restore` fails and leaves no object behind | MET | `test_a_wrong_or_damaged_backup_restores_nothing`, `test_a_plain_sql_script_is_not_accepted_as_an_archive` |
| An archive of another schema (newer revision, empty or missing revision table, missing table, missing column, removed constraint) restores — the tool cannot know — but the service refuses to start and changes nothing | MET | `test_a_backup_of_another_schema_restores_but_is_never_served` |
| A restore that fails after loading the data rolls everything back; without the two flags the copy keeps every row but misses a key, and only the service's start-up check stops it | MET | `test_a_restore_that_fails_after_loading_the_data_leaves_nothing_behind`, `test_without_the_required_flags_a_failed_restore_leaves_a_copy_the_service_refuses` |
| Restoring twice, or into a database that already holds conversations, fails as a whole and changes nothing | MET | `test_restoring_twice_changes_nothing_the_second_time`, `test_restoring_over_a_database_with_other_data_does_not_merge_into_it` |
| A backup holding a `PROCESSING` turn restores byte-identically; the next start-up recovery fails that turn before the first request and the same `turn_id` completes (question reused, only the answer is new) | MET | `test_a_backup_holding_an_in_flight_turn_restores_unchanged_and_is_recovered_at_start` |
| No database and no dump file is left behind; the dump directory is 0700 and its files 0600; the harness never carries a tool's output into an assertion | MET | `test_the_rehearsal_leaves_no_database_and_no_file_behind`, `test_a_failed_tool_call_leaves_no_conversation_data_in_what_a_test_can_print` |
| The tooling refuses the operating ports before starting any process | MET | `test_the_backup_tools_refuse_an_operating_port_before_running_anything` |

### 9.3 Findings that shape the procedure

1. **The environment marker is not part of a dump** (custom format, taken without `--create`). Good for safety: a restore cannot copy a
   `test` marker onto an operating database or the reverse. Consequence: the operator must mark the restored database explicitly,
   and for the operating database that is the A-6 decision on its marker (row 5).
2. **Restore into a new empty database, schema and data together.** A `--data-only` restore into an already migrated database failed on a foreign-key check
   (observed while building the rehearsal, not pinned by a test: the tables loaded in name order, so `citation_snapshots` rows arrived before their
   `messages`; avoiding that needs `--disable-triggers`, hence a superuser). Not a supported path.
3. **Both `--single-transaction` and `--exit-on-error` are required.** Removing the first made two rehearsal tests fail.
4. **`pg_restore` and `pg_dump` output quotes key values** (`DETAIL: Key (…)=(…)`). Do not log it, paste it into a ticket or keep it as a CI artifact.
   Dump files themselves hold conversation text: owner-only permissions, encrypted storage and a retention rule are needed before any
   scheduled backup (row 14); the delete API does not reach backups.
5. **The service is the last line of defence, not the restore tool.** A schema or environment mismatch restores without complaint and is
   caught only by the start-up checks (ADR-016 §10.3, §10.10), which are read-only and leave the database as restored.

### 9.4 Not covered

A restore into the live database name while a service runs (stop the service first; the instance lock is a session lock and is not part of
a backup); a backup taken while requests are in flight; a `pg_restore` process killed half-way (single-transaction semantics are PostgreSQL's,
not exercised by a kill); a major-version difference between dump tool and server; restoring an older backup over newer exchanges; encryption,
scheduling and retention; any operating cluster. These stay OPEN under row 8.
