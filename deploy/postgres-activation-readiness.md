# PostgreSQL Conversation store — activation readiness (M8-7-5)

A **review**, not an approval. ADR-016 A-6 (applying the store to the operating `dask`
database) is **Open**. Since M11-5-10 the code *can* admit `production`
(`Settings.POSTGRES_ENVIRONMENTS == ("local", "test", "production")`) — but only with the
conditions of §12, none of which is a setting, and a release that carries this code still runs on
the in-process store until an operator sets `DASK_CONVERSATION_STORE=postgres`; that value is what
A-6 authorises. Nothing here touched the operating PostgreSQL (5433), the Docker PostgreSQL (5432)
or the running `dask.service`; everything below was exercised on a throwaway cluster and, for
systemd, in transient *user* units named `dask-m875-*`.

Canonical sources: `docs/adr/ADR-016-postgresql-conversation-persistence.md` (§10.2 settings,
§10.10 guards and DB-side measures), `docs/adr/ADR-017-conversation-turn-crash-recovery.md`
(§10.5 operator tool, §10.9 unknowns, §10.10 extra A-6 conditions), `deploy/README.md`
(runbook for one stranded turn), `migrations/README.md`. This file does not restate their
decisions; it records what was verified and what is left.

**Updated 2026-10-23 (M11-5-10).** Production admission in code, the start-up guard for the runtime
role and target (`verify_production_runtime`), the owner/runtime provisioning scripts
(`deploy/postgres/`) and the activation order (§12) are new; rows 4 and 5 of the checklist changed
accordingly and are explained in §12. No row was closed by approval.

**Updated 2026-10-22 (M8-9, documentation correction).** The schema head is now revision `0002`
with five tables (`structured_result_snapshots` added, ADR-016 §11). The checklist, the rollback
(§4) and the environment-file question (§6) were corrected for that, §10 drafts the operating
migration procedure, and §11 records what a read-only look at the host found. Nothing here was
run against the operating PostgreSQL, `dask.service`, `/etc/dask/dask.env` or `/opt/dask/current`,
and A-6 is still **Open**.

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
| Revision `0002` and five tables: the expected revision is the Alembic head; a `0001` database, a `0002` marker over the `0001` schema and `0002` drift are refused at start-up; a failed `0002` upgrade leaves `0001` untouched; `downgrade` to `0001` is refused while a structured answer exists and changes nothing | MET | `test_postgres_wiring_contracts.py::test_the_expected_schema_revision_is_the_alembic_head`, `test_postgres_startup_safety.py::test_a_database_still_at_revision_0001_is_refused_by_this_release`, `…::test_the_head_marker_row_over_the_0001_schema_is_refused_by_the_catalog_check`, `test_postgres_migrations.py::test_a_failed_0002_upgrade_leaves_0001_untouched`, `…::test_downgrade_is_refused_while_a_structured_answer_exists_and_changes_nothing` |
| Failed migration leaves no partial schema; `upgrade head` twice is a no-op | MET | `test_postgres_migrations.py::test_a_failed_upgrade_leaves_no_partial_schema`, `…::test_upgrade_head_twice_is_a_no_op` |
| DML-only runtime role (granted all five tables, `structured_result_snapshots` included) can serve, recover and run the operator tool, and cannot change schema, revision or marker | MET | `…::test_a_dml_only_role_can_serve_…` (SQLSTATE 42501 for 7 statements) |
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
| 4 | **Database accounts**: runtime role DML-only, separate owner role for migrations, no `CONNECT` for dev/test roles | OPEN (script written, not run) | `deploy/postgres/01_provision.sql`, `02_grants.sql`, `03_verify.sql` create the two roles, revoke `PUBLIC`'s `CONNECT`/`TEMPORARY`/`CREATE` and `CREATE` on `public`, grant the runtime role exactly DML on the five tables and `SELECT` on `alembic_version`, and verify it from the catalog. Run on a throwaway cluster only (`test_postgres_production_guard.py`, `test_postgres_existing_database_takeover.py`). **An existing database owned by the runtime role (the reported shape of `dask`/`dask_app`) is handled by §13**, not by the first draft, which stopped there. Still missing for the operating cluster: the run itself, the A-6 approval, and `pg_hba.conf` (not readable by the development account; the scripts cannot see it, `03_verify.sql` says so). The application now also **refuses to start in production** as anything but that runtime role (§12) |
| 5 | **Environment marker of the operating DB** and the code change that lets `production` use the store | OPEN (code ready, marker not set) | The code change is made (§12): `production` is admitted together with a `production` marker, a local direct URL, revision `0002` and the runtime-role check. The marker itself is set by `01_provision.sql` (literal `production`; it refuses to overwrite another value) and has not been set on the operating database. What stays open is the approval to do so, and to switch the store on |
| 6 | **Server settings**: `tcp_keepalives_*`, `idle_session_timeout`, `max_connections` of the operating cluster | BLOCKED | Not inspectable without operating access. File-level view (§11, read-only): the operating cluster's `postgresql.conf` sets none of `tcp_keepalives_*`, `idle_session_timeout` or `archive_mode`, so the server defaults apply unless `postgresql.auto.conf` (not readable) says otherwise; `max_connections = 100`. The lock connection sets its own `idle_session_timeout = 0` and statement timeout; pool 10 + lock 1 (+3 for the operator tool) is far below the default 100 |
| 7 | **Session advisory lock works on the operating DB** | BLOCKED | Verify read-only on a restored copy first (ADR-017 §10.10) |
| 8 | **Backup and restore** | OPEN | Rehearsed on a disposable cluster (§9): `pg_dump -Fc` → `pg_restore --single-transaction --exit-on-error` into a new empty database round-trips rows, schema and API behaviour, and the failure modes are fail-closed. Still missing for the operating database: a scheduled backup, an encryption-at-rest and retention decision for the dump files (row 14), who restores and when, and a rehearsal against a copy of the operating data. A restored older backup loses the exchanges made after it. Host level (§11): no PostgreSQL backup job and no WAL archiving were found for the operating cluster |
| 9 | **Schema migration procedure** | OPEN | Mechanics verified (explicit `alembic upgrade head` from `0001` to `0002` in one transaction, atomic on failure, never run by the service; `downgrade` destroys data — test databases only). The operating sequence is **drafted in §10 and, for roles and grants, scripted in `deploy/postgres/`** (not executed on 5433, not approved); who runs it and the approval are still missing. The operating release venv has no Alembic until it is synced with `--extra postgres` (row 18) |
| 10 | **Incident runbook** | OPEN | Drafted in §3; needs on-call review. The single-turn procedure (R1) is in `deploy/README.md` |
| 11 | **Secrets and accounts** | BLOCKED (service account created, not in use) | Production service runs as an ordinary developer account and its environment file is readable by that account's group (see Findings). A dedicated service user and a mode decision (`0640 root:<service-group>` in the README, `0600` in ADR-016 §10.10 item 5; options in §6) are needed before a database password goes into that file. Read-only facts (§11): the unit runs as the development account `modeep02`, and the file is `0640 root:modeep02`. M11-5: a dedicated Linux `dask` service account exists; the unit does not use it yet and the file mode (§6.1) is still undecided — switching the unit's `User=` is part of the approved activation (§12 step 8), not of this change |
| 12 | **Monitoring** | OPEN | No metrics. Minimum: journald alerts on the events in §3, `systemctl show dask -p NRestarts,Result,ExecMainStatus`, an external `/health` probe (it turns 500 when the lock is lost) |
| 13 | **Rollback plan** | OPEN | Redrafted in §4 for revision `0002` (the earlier draft assumed one revision); needs approval |
| 14 | **Retention of stored conversations** | OPEN | Questions and answers are stored, and the delete API removes them — but not from backups. The code has no TTL or purge, so stored conversations only leave through the delete API. A retention decision is needed before backups exist |
| 15 | **Preflight does not probe the database** | OPEN | `ExecStartPre` only loads settings. The service itself fails closed at start (verified), so this is a convenience, not a safety gap |
| 16 | **Start order with a local PostgreSQL** | OPEN | The unit has no `After=` for the database service. A start before PostgreSQL is up fails cleanly and is retried every `RestartSec` (verified shape), so it is noise, not a hazard |
| 17 | **Provisional timings** (check 5 s, timeout 5 s, grace 10 s, keepalive ≈ 25 s) | OPEN | Constants in `wiring.py`, never measured on a real network or database. ADR-017 §10.9 |
| 18 | **Release and dependencies**: the operating release predates the PostgreSQL work — no adapter, no migrations — and its venv has no SQLAlchemy, psycopg or Alembic; `previous` is older still | OPEN | `deploy/README.md` now syncs with `--extra postgres` (M8-9; the adapter is imported only when the store is selected). A new release has to be built and run with the in-process store first; PostgreSQL stays a separate, later step (§11) |
| 19 | **Host reliability**: the operating cluster's log shows automatic recovery after an unclean shutdown on 2026-10-21 and again on 2026-10-22, and §7 notes hardware faults on this host | OPEN | A decision is needed on whether conversation data may live on this single host before off-host backups exist (row 8) |

Nothing in this list is satisfied by this document; items 6, 7 and 11 (and the `pg_hba.conf` part
of 4, and the approval behind 4 and 5) need access or a decision that is not this review's to make.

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

## 4. Rollback (draft, redrafted for revision `0002` in M8-9)

The earlier draft said the schema had one revision, so there was nothing to downgrade. That is
wrong: there are two (`0001`, `0002`), the service requires the **exact** head, and the release
that is "the previous one" may not know the store at all. Rolling back is therefore a choice among
four different things, only the first of which is safe:

| Roll back to | What happens when the database is at `0002` and the store is in use | Verdict |
|---|---|---|
| A release that supports `0002` and ADR-017 (a later or earlier build of the same schema) | Works. Data and schema stay; the start-up checks pass | Safe. This is the only rollback to plan on |
| A release built for `0001` (PostgreSQL-capable, before structured answers) | Refuses to start ("newer revision it has not reviewed"). `alembic downgrade 0001` would be needed first; it is **refused** while any `STRUCTURED_ANSWER` message exists and, when allowed, drops `structured_result_snapshots`. Production would never have run a `0001` build (activation starts at `0002`), so this is a dev/test path | Do not plan on it |
| A release that does not know the PostgreSQL store (the current operating release, or `previous`) | Starts, because settings reading ignores unknown `DASK_*` variables, and serves an **empty in-process store** while `/health` and `smoke.py` stay green. The stored conversations are unreachable, new ones vanish at the next restart (read from the old release's code, not executed) | **Dangerous because silent.** Never as a reflex |
| A PostgreSQL-capable release older than ADR-017 (no instance lock, no start-up recovery) | Stranded `PROCESSING` turns stay stranded | Forbidden |

Rules that follow:

- After activation, **go forward only**: between releases that support `0002` and ADR-017. Keep a
  supported release as `previous`; once the first PostgreSQL release is live, re-point `previous`
  away from the pre-PostgreSQL one.
- After every release switch, check the start-up log line `chat runtime assembled`: its
  `conversation_store` must be `postgres` (`journalctl -u dask -o cat --since "<time of restart>"`
  and look at that line). `smoke.py` cannot tell.
- Never run `alembic downgrade` against a live database. `downgrade base` deletes all data
  (test databases only, ADR-016 §6 item 5); `downgrade 0001` is refused with structured answers.
- **Store off** (remove `DASK_CONVERSATION_STORE=postgres`) returns to the in-process store. The
  stored conversations stay in the database, unreachable until the store is selected again. It is
  an emergency switch for an outage, not a rollback of data: say so to users, because histories
  appear empty.
- **Data rollback** is a restore: from a backup into a **new empty database**, then point the URL
  at it (§9.2 procedure; the dump carries no environment marker, so the restored database must be
  marked and checked before the service starts). Everything after the backup is lost.
- Never run a release older than ADR-017 against a database that has the store enabled.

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
| Environment file mode: `deploy/README.md` installs `0640 root:<service-group>`; ADR-016 §10.10 item 5 says root-owned `0600` | **Decision needed, not changed.** Options and effects: §6.1. (Read-only fact, §11: the file today is `0640 root:modeep02` and the unit runs as `modeep02`.) |
| Marker of the operating database | Reworded in `deploy/README.md` to agree with ADR-016 §10.10 item 1: never a `local`/`test` marker; an explicit `production` marker matches no non-operating process |
| Pool and timeout variables | `deploy/dask.env.example` lists all six (commented, with defaults); names and defaults are tested against ADR-016 §10.2 |
| Pooler / direct connection | Stated in `deploy/dask.env.example` next to the URL, and in checklist #1 |
| Stale wording | `deploy/dask.env.example` said the block lasts "until the Crash Recovery decision (ADR-017)"; that decision is made, the block now waits for A-6 |
| A-6 prerequisites | ADR-017 §10.10 lists six; each maps to a checklist row (#1 pooler, #3 rolling, #4 roles, #6 server settings, #7 lock on the operating DB, #10 runbook), checked by a test |
| Stranded-turn procedure | `deploy/README.md` (8 steps) is a superset of ADR-017 §10.5 (4 steps); no disagreement |
| Revision and table count | Corrected in M8-9: ADR-016 §1/§3.3/§7/§10.10 keep their original (0001, four tables) text with a dated note pointing to `0002` and five tables (§11); this file and `migrations/README.md` state `0002`. The code constant is `EXPECTED_SCHEMA_REVISION = "0002"`, pinned to the Alembic head by a test |
| `uv sync` extras | `deploy/README.md` lacked `--extra postgres`; added in M8-9 (§11) |

### 6.1 Environment file mode: options, no choice made

systemd reads `EnvironmentFile=` as root, so the **unit** works with either mode. What differs is
who else can read the database password, and which README commands keep working. The README runs
the preflight, `corpus_check.py` and the stranded-turn tool *as the service user* with the file
sourced.

| Option | Mode | Who can read the password | Effect on the README commands | Needs |
|---|---|---|---|---|
| A (README today) | `0640 root:<service-group>` | every member of the group; today that is the `modeep02` development account and everything it runs | work as written | nothing; **combine with a dedicated service user** so the group holds only the service |
| B (ADR-016 §10.10 item 5) | `0600 root:root` | root only | the three commands cannot source the file as the service user; they must run through root (for example `sudo` then `runuser`), which also changes the incident runbook for a stranded turn and the text pinned by `test_recover_turn_runbook.py` | README and runbook amendment; incident steps get longer |
| C | `dask.env` stays `0640` for non-secret settings; `DASK_DATABASE_URL` in a second `EnvironmentFile=` at `0600 root:root` | root only (for the password) | the commands that need the URL (the stranded-turn tool, a manual preflight with the store on) must run with the second file, i.e. through root | a unit-file change plus the same runbook amendment as B |
| D | URL without a password; the password in a libpq password file (`0600`, owned by the service user, path via `PGPASSFILE`) | the service user | work as written, no password in the environment file or in the process environment | **not verified in this repository** — psycopg/libpq support it, but no test covers a URL without a password, and the lock and recovery connections must be checked too |

The choice interacts with the open question of a dedicated service user (row 11). It is not made
here; ADR-016 §10.10 item 5 carries a dated pointer to this table.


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

## 10. Operating migration procedure (draft — not approved, never executed)

For an operating database that does **not yet hold the Conversation schema**: apply revisions
`0001` and `0002` together. Alembic runs only when an operator starts it; the service never
migrates (ADR-016 §10.10). The old release does not use the database, so migrating first and
deploying later is safe (ADR-016 §11.2: "migrate first, deploy later"). Every command below is
text for review. None was run against 5433.

**Preconditions — any "no" stops the procedure**

1. A-6 is approved in writing, with the decisions this review lists (accounts, file mode, marker
   value and the code change that admits it, backup and retention).
2. A release was built with `--extra postgres` at `/opt/dask/releases/<revision>` and
   `.venv/bin/alembic --version` runs there; the release carries `alembic.ini` and `migrations/`.
3. An owner role (DDL; used only for this step) and a runtime role (DML only) exist, created by the
   reviewed `deploy/postgres/01_provision.sql` (row 4), which also sets the `production` marker.
4. A backup of the target taken within the hour exists and its restore was rehearsed on a
   disposable database (§9.2). Dump files are owner-only (`0700` directory, `0600` files).
5. The approval record names host, port and database. The procedure confirms the target by
   asking the server, never by trusting an environment variable.

**Steps**

1. *Identify the target (read-only).* As the owner role, prompting for the password:
   `psql "host=127.0.0.1 port=<port> dbname=<database> user=<owner>" -c "select current_database(), inet_server_port(), version()"`.
   The values must equal the approval record. Then list `public`: `\dt public.*` and
   `select to_regclass('public.alembic_version')`. Expected: none of the five tables and `NULL`.
   Other tables (another application's data) or a revision that is neither absent, `0001` nor `0002`:
   **stop and escalate**.
2. *Back up.* `pg_dump -Fc --no-owner --no-privileges -f <dir>/<name>.dump -d <database>`; check it
   lists (`pg_restore --list <file>` without printing it into a ticket); record size and SHA-256.
3. *Migrate.* From the release directory, with the URL typed hidden and never echoed, never in
   `dask.env`, never in shell history:
   `read -rs DASK_DATABASE_URL && export DASK_DATABASE_URL` (a `postgresql+psycopg://` URL of the
   owner role), then `.venv/bin/alembic -c alembic.ini upgrade head`, then `unset DASK_DATABASE_URL`.
   Expected: `Running upgrade  -> 0001` and `Running upgrade 0001 -> 0002`, applied in one
   transaction (a failed upgrade leaves nothing behind, `test_a_failed_upgrade_leaves_no_partial_schema`;
   a second `upgrade head` is a no-op, `test_upgrade_head_twice_is_a_no_op`). On failure do not
   retry blindly: the message names no URL; the database is unchanged; fix the cause and rerun.
   Never `stamp`, `downgrade`, `--sql` or `--autogenerate`.
4. *Verify the schema (read-only).* `.venv/bin/alembic -c alembic.ini current` prints
   `0002 (head)`; `select version_num from alembic_version` is `0002`;
   `select table_name from information_schema.tables where table_schema = 'public' order by 1`
   returns `alembic_version` plus exactly `citation_snapshots`, `conversations`, `messages`,
   `structured_result_snapshots`, `turns`; the definition of constraint `ck_messages_result_type`
   (`select pg_get_constraintdef(oid) from pg_constraint where conname = 'ck_messages_result_type'`)
   mentions `STRUCTURED_ANSWER`; `select count(*)` of each of the five tables is 0.
5. *Marker.* Set by `01_provision.sql` (literal `production`, run before Alembic) and read back by
   `03_verify.sql` from the database-wide row of `pg_db_role_setting`. It must never be `local` or `test`.
6. *Privileges (ADR-016 §10.10 items 2–3).* Scripted: `01_provision.sql` (database, schema) and
   `02_grants.sql` (tables), verified by `03_verify.sql`; see `deploy/postgres/README.md`. In words: first list the roles and who connects to the database
   (another application may use it). Then: `revoke create on schema public from public`,
   `revoke connect on database <database> from public`, `grant connect on database <database> to <runtime>`,
   `grant usage on schema public to <runtime>`, `grant select, insert, update, delete on conversations, messages, turns, citation_snapshots, structured_result_snapshots to <runtime>`,
   `grant select on alembic_version to <runtime>`.
7. *Verify privileges (read-only).* `has_table_privilege('<runtime>', '<table>', 'SELECT,INSERT,UPDATE,DELETE')`
   is true for the five tables; `has_schema_privilege('<runtime>', 'public', 'CREATE')` and
   `has_database_privilege('<runtime>', current_database(), 'CREATE')` are false;
   `has_database_privilege('<a development role>', current_database(), 'CONNECT')` is false.
8. *Record.* `alembic current`, time, operator, dump size and hash. Not the output of `pg_dump` or
   `pg_restore` (it quotes key values).
9. *Hand-off.* This procedure does not start or restart anything and does not edit `dask.env`.
   Activation (new release, the three variables, restart, the `conversation_store` check of §4) is a
   separate approved step.

**Abort criteria**: a target that is not the approved one; other tables in `public`; an unexpected
revision; a failed backup; any error whose cause is not understood. After an abort the database is
either unchanged (a failed upgrade) or fully at `0002` (a finished one); there is no half state.

## 11. Read-only look at the host (M8-9, 2026-10-22)

Facts collected without connecting to any database and without touching the unit, the environment
file's contents, or the release. They are why rows 6, 8, 11, 18 and 19 read as they do.

| Fact | How it was read |
|---|---|
| The operating release is `00605c4…` (2026-10-07), 67 commits behind `main`; it has no PostgreSQL adapter, no `migrations/`, and no SQLAlchemy, psycopg or Alembic in its venv; `previous` is `3d8d92e…` | `readlink -f /opt/dask/current`, directory listing, `git log`, the venv's `site-packages` |
| The unit runs as `modeep02` (also in the `sudo`, `lxd` and `adm` groups); `/etc/dask/dask.env` is `0640 root:modeep02` | `systemctl show dask -p User -p Group`, `stat` (metadata only; the contents were not read) |
| Operating PostgreSQL 14.24 is the `main` cluster on `127.0.0.1:5433`; a `dasktest` cluster on 5434 and the Docker PostgreSQL on 5432 run on the same host; no connection pooler process exists | `pg_lsclusters`, `ss`, process list |
| `postgresql.conf` of `main`: `max_connections = 100`, `ssl = on`; no `tcp_keepalives_*`, `idle_session_timeout` or `archive_mode`. The effective values (`postgresql.auto.conf`) and `pg_hba.conf` are not readable | the world-readable config file |
| No PostgreSQL backup job or timer (only the operating system's own package-database backup) | `systemctl list-timers`, cron listings |
| The cluster log shows "not properly shut down; automatic recovery" at the starts on 2026-10-21 17:53 and 2026-10-22 07:45, recovered without error | the `adm`-readable server log (non-statement lines) |
| CI `PostgreSQL E2E` passed on `main` at the commit this correction was made on (the local suite skips the PostgreSQL tests: no `DASK_TEST_DATABASE_URL`) | `gh run list` |

Not known: whether a `dask` database exists on 5433 and what else is stored in it; the effective
server settings; the roles and `pg_hba.conf` rules; the size of the data directory.

## 12. Production admission and activation order (M11-5-10)

Prepared, **not approved, not run**. ADR-016 A-6 stays Open; this section records what the code
now enforces and the order in which an approved activation would proceed.

### 12.1 What the code enforces (all tested, none a setting)

| # | Condition | Where | Test |
|---|---|---|---|
| E1 | `DASK_ENVIRONMENT` set explicitly when the store is `postgres` | `load_settings` | `test_production_postgres_still_needs_the_environment_to_be_explicit` |
| E2 | environment in the allow-list `local`/`test`/`production` (`staging`, `prod`, typos refused) | `Settings` | `test_postgres_is_refused_outside_the_allow_listed_environments` |
| E3 | production URL: `postgresql+psycopg://`, loopback address / `localhost` / one normalized absolute local socket directory (`host=`, empty authority, no comma/`..`) only, one host, a named role and database, and **no libpq parameter outside `host`/`port`/`sslmode`/`passfile`** (`service`, `options`, `user`, `dbname` … refused); the message never quotes it. Also what `ExecStartPre` preflight reads | `Settings` (`_validate_production_database_url`) | `test_production_refuses_a_url_that_is_remote_ambiguous_or_incomplete`, `test_production_refuses_socket_and_parameter_forms_that_can_leave_this_host_or_change_the_role` |
| E4 | the other production settings (admin secret, exact CORS, fixed rate/upload) | `Settings` | `test_production_postgres_needs_the_other_production_settings_too` |
| E5 | the database's own database-wide `dask.environment` equals the process's environment — a production process needs `production`, and a `local`/`test` process is refused on it | `verify_database_environment` | `test_a_production_start_needs_the_production_marker`, `test_a_process_of_another_environment_still_cannot_use_the_production_database` |
| E6 | schema is exactly revision `0004` with the expected catalog (since M11-4: `0003` plus the budget guard's tables and the response-verification columns, ADR-023; `0003` added the usage ledger, ADR-022) | `verify_schema_revision` | `test_a_production_start_needs_exactly_the_supported_revision` |
| E7 | the server reports the URL's database name and its own `port` setting equal to the URL's (authority, else `port=`, else 5432; also over a socket), a loopback address over TCP, the **session** role is the URL's user and equals `current_user`, and that role is the runtime role: no `SUPERUSER`/`CREATEDB`/`CREATEROLE`/`REPLICATION`/`BYPASSRLS`, owns nothing in the database (relations, schemas, functions, types, the database itself) and is in no owner's membership, in none of `pg_write_all_data`, `pg_read_all_data`, `pg_read/write_server_files`, `pg_execute_server_program`, `pg_signal_backend`, no `CREATE` on `public` or the database, DML on the five tables, only `SELECT` on `alembic_version`, no `TRUNCATE`/`REFERENCES`/`TRIGGER` | `verify_production_runtime` (`postgres_production_guard.py`) | 17 drift cases plus owner/superuser/port/name cases in `test_postgres_production_guard.py`; the verify script refuses the same drifts |
| E8 | E5–E7 run **before** the instance lock is taken and before start-up recovery writes; an over-privileged role leaves a stranded turn `PROCESSING`, holds no lock | `build_conversation_store` | `test_a_production_start_with_an_over_privileged_role_stops_before_the_lock_and_before_recovery` |

Any failure stops start-up; nothing falls back to the in-process store.

Not enforced by code (so they remain operator duties under A-6): which database is "the"
operating one (the marker and the approval record say so); the network path (`pg_hba.conf`, no
tunnel — a tunnel that ends on loopback of another host and keeps the port is not detected);
column-level grants and default privileges; that the unit runs as the `dask` account; the mode of
`dask.env` (§6.1).

### 12.2 Order of an approved activation

Each step is a separate act; none is performed by this change.

1. Approval record (A-6): host, port, database, owner and runtime role names, backup and retention
   decision (rows 8, 14), the `dask.env` mode (§6.1), who is on call (row 10).
2. Build a release with this code (`--extra postgres`) and run it with the **in-process** store first
   (row 18). Do not set `DASK_CONVERSATION_STORE`.
3. Back up and rehearse the restore (§9.2, §10 steps 1–2).
4. `deploy/postgres/00_inspect.sql` (read-only) and, for the existing `dask` database, the §13 procedure
   (`01_provision.sql` dry run first, with the switches it needs), then the two passwords, then
   `alembic upgrade head` as the owner role, `02_grants.sql` as the owner role, `03_verify.sql`
   (`deploy/postgres/README.md`). The application guard is not a substitute: it checks at start,
   the scripts put the state there.
5. Read `pg_hba.conf` by hand: only the two roles, only from this host, no developer role.
6. Put `DASK_CONVERSATION_STORE=postgres` and the **runtime** role's URL into `/etc/dask/dask.env`
   (never the owner's). Run the preflight as the service account with that file: it must pass
   without opening a connection.
7. Switch the unit's `User=`/`Group=` to the `dask` account and install the file with the decided
   mode (§6.1), then restart once. The start log must show `conversation store ready`
   (`instance_lock: held`) and `chat runtime assembled` with `conversation_store: postgres` (§4);
   `smoke.py` cannot tell.
8. Keep going forward only (§4). The emergency switch is removing the variable (history then appears
   empty).

Steps 4 and 6–7 need the approval; steps 2–3 may be done earlier. Steps 6–7 are the activation;
until they happen the running service is unchanged.

## 13. Taking over an existing database owned by the runtime role (M11-5-10 review)

Prepared, **not run**, A-6 still Open. Procedure and rationale: `deploy/postgres/README.md`, section
"Existing database". This section is the review record: what the first version of `01_provision.sql` did
with such a database, what changed, what a take-over can disturb, and the manual approvals it needs.

### 13.1 The finding

The operating `dask` database is reported (ADR-016 §2 item 5, a guide's report, not verified by a
connection) to be owned by `dask_app` — the role that is meant to become the **runtime** role. The first
`01_provision.sql` stopped at "the runtime role owns the database" and advised a manual `ALTER DATABASE
… OWNER`. Reproduced on a throwaway cluster: a database, schema `public` and six tables owned by the
legacy role. Doing only that one `ALTER` would have left `public` and the tables with the old owner, and
`verify_production_runtime` (rightly) refuses a runtime role that owns them: the procedure did not
reach a state the application accepts, and its one advised step was a hand-run, unreviewed statement.

### 13.2 What `01_provision.sql` does now

| Question | Answer (tested in `test_postgres_existing_database_takeover.py`) |
|---|---|
| Where does it stop on an existing database? | In this order: wrong target; foreign marker; foreign relations in `public`; other objects either role owns (schemas, functions, types); default privileges / role-level `role` setting; runtime role owns the database, `public` or the tables; role attributes/memberships; other connected roles. `test_without_a_switch_the_script_stops_at_the_database_owner_and_changes_nothing`, `test_foreign_data_and_odd_configuration_stop_the_takeover_whatever_the_switches_say` |
| How is ownership moved? | `-v adopt_runtime_ownership=yes`: database, `public` and the Conversation tables to the owner role, in the one transaction that also creates the roles, with an in-transaction post-condition that the runtime role owns nothing left. `test_a_database_owned_by_the_runtime_role_is_moved_to_the_owner_role_and_then_served` (5 layer combinations, data preserved, `02`/`03`/production start pass), `test_a_takeover_that_fails_half_way_rolls_back_to_the_old_owner` |
| Can the operator see the outcome first? | `00_inspect.sql` (read-only) and `-v dry_run=yes` (every statement, then rollback; the same code path). `test_a_dry_run_runs_every_check_and_statement_and_changes_nothing`, `test_the_inspect_script_is_read_only_and_shows_what_the_decision_needs` |
| Is it repeatable? | Yes; a second run changes nothing. `test_the_takeover_is_idempotent_and_a_second_run_changes_nothing` |
| `public` ownership and direct privileges | Schema owner is checked and moved; direct privileges on database, schema and tables are revoked from `PUBLIC`, owner and runtime role and re-granted exactly (`ALTER … OWNER` carries the old owner's privileges to the new owner, which the revoke then removes) |

### 13.3 What role changes can disturb (roles are cluster-wide)

| Change | Scope | Safeguard |
|---|---|---|
| Dropping `SUPERUSER`/`CREATEDB`/`CREATEROLE`/`REPLICATION`/`BYPASSRLS` from an existing role | every database and service using the role | refused without `accept_existing_role_changes=yes`; the message lists each loss and every other database where the role owns or is granted anything (`test_the_error_names_every_other_database_the_role_is_used_in_and_touches_none_of_them`) |
| Revoking the runtime role's memberships | everything relying on them | same switch; memberships listed |
| Revoking `PUBLIC`'s `CONNECT`/`TEMPORARY`/`CREATE` on the database | other applications and developers | active non-superuser sessions block it until `accept_other_roles_lose_access=yes` (`test_a_role_connected_through_public_connect_must_be_acknowledged`). Roles not connected at that moment are invisible: the client inventory and `pg_hba.conf` are the operator's |
| Ownership changes | this database only | objects owned in other databases are never reassigned (no `REASSIGN OWNED`, no `DROP OWNED`) |

Consequence for the decision: **if `dask_app` is used by anything else on the cluster, do not reuse the
name** — create a new runtime role. The application guard refuses a role that keeps `CREATEDB` or the like,
so "keep the attribute for the other service" is not an option for the role this store uses.

### 13.4 Unix socket and actual-role checks, reviewed

| Finding | Fix | Test |
|---|---|---|
| `host=/dir,10.0.0.5` passed the URL rule (libpq reads a host list) | one normalized absolute directory; no comma, `..`, `//`, trailing slash, NUL | `test_production_refuses_socket_and_parameter_forms_that_can_leave_this_host_or_change_the_role` |
| `service=`, `options=`, `user=`, `dbname=`, `target_session_attrs=` passed | allow-list `host`/`port`/`sslmode`/`passfile`; a port in two places refused | same |
| A socket connection had no port check (`inet_server_port()` is NULL) | compare the server's `port` setting with the URL's (authority, `port=`, else 5432) | `test_a_socket_style_url_is_checked_against_the_servers_own_port` |
| `current_user` was judged, not the login: `options=-c role=<runtime>` on an owner or superuser login passed | `session_user = current_user` and equal to the URL's user | `test_the_guard_judges_the_session_role_not_a_role_the_session_was_switched_to`, `test_the_guard_refuses_a_session_user_the_url_does_not_name` |
| Objects other than relations/`public`/database (functions, types) owned by the runtime role were not seen | `pg_shdepend` ownership of this database, also in `03_verify.sql` | `test_the_guard_refuses_a_runtime_role_that_owns_any_other_object_of_the_database` |

Still not detectable by the application: `PGHOSTADDR`/`PGSERVICE`/`PGOPTIONS` in the unit's environment
beyond what the server-side checks reveal (a redirected TCP connection shows as a wrong address, port or
database; a switched role as a session mismatch), a tunnel that ends on another host's loopback with the same
port, and whether the socket directory is the intended one (the connection works, so it exists).

### 13.5 Manual approvals this adds to A-6

1. Decide **reuse `dask_app` or a new runtime role** after reading `00_inspect.sql` sections 5–6 (13.3).
2. Approve the three switches individually, each against what the dry run printed: ownership adoption,
   existing-role changes, loss of `CONNECT` for the named roles.
3. Name the owner role and confirm it does not exist yet or is dedicated to this database.
4. Inventory clients of the `dask` database and read `pg_hba.conf` (neither is visible to the scripts).
5. Backup and restore rehearsal before the real `01` (row 8).

## 14. Role reuse, direct privileges and the socket directory (M11-5-11)

Prepared, not run; A-6 Open. Gaps found when §13 was re-read against the requirement "do not disturb other
services, and offer a dedicated runtime role":

| Gap | Fix | Test |
|---|---|---|
| The "new dedicated runtime role" alternative could not be carried out: `01` moved only what the **runtime** role owned. A database owned by a third role (the old `dask_app`) passed `01` and failed `02` ("not owned by the owner role"), leaving a DDL-capable owner behind | `01` stops on any non-superuser owner it was not told about; `-v legacy_owner=<role>` (with `adopt_runtime_ownership=yes`) moves what that role owns, never alters the role, and requires that it ends up owning nothing in the database. Option A/B comparison: `deploy/postgres/README.md` | `test_a_database_owned_by_a_third_role_stops_unless_that_role_is_named`, `test_a_new_runtime_role_takes_over_from_a_legacy_owner_that_is_left_untouched`, `test_a_legacy_owner_must_be_a_real_ordinary_third_role`, `test_something_the_legacy_owner_owns_besides_the_moved_objects_stops_the_takeover`, `test_a_session_of_the_legacy_owner_counts_as_losing_access` |
| `03_verify.sql` did not see direct privileges of other roles (database, `public`, tables) nor column-level grants; a leftover grant to the old owner or another service passed | fails on them; `02` still removes only `PUBLIC`'s and the runtime role's, so other roles' grants are never silently revoked | `test_the_verify_script_fails_on_a_direct_privilege_left_to_any_other_role` |
| `00_inspect.sql` failed on a database without `alembic_version` (parse error), i.e. on exactly the empty or unmigrated database it is meant for | existence is decided before the statement | the `db-only` and `tables-only` cases of `test_a_new_runtime_role_takes_over_from_a_legacy_owner_that_is_left_untouched` run it |
| A socket directory under `/tmp`, `/var/tmp` or `/dev/shm` was accepted: any local user can create the socket file there and answer as the database | `Settings` refuses those roots (by path component, not prefix); `ExecStartPre` preflight checks the real directory — symlinks resolved, root/`postgres` owner, not world-writable, no world-writable ancestor without sticky | `test_production_refuses_a_socket_directory_in_a_shared_writable_location`, `test_an_untrustworthy_socket_directory_fails_the_preflight`, `test_a_symlink_into_a_shared_location_is_resolved_before_it_is_trusted` |

Impact analysis of the role statements, restated for the decision (details §13.3): `ALTER ROLE`/`REVOKE` of
memberships act cluster-wide and run only after `accept_existing_role_changes=yes` names them; Option B
avoids them entirely for the old role (the new role has nothing to lose). `REVOKE ALL ON DATABASE … FROM
PUBLIC` affects only this database. Ownership moves affect only this database.

Manual approvals added to §13.5: choose Option A or B on the evidence of `00_inspect.sql`; if B, name the
new runtime role and plan the repointing of every client of the old role; decide each direct privilege
`03_verify.sql` reports on a case-by-case basis (it is never revoked automatically); confirm the socket
directory (if used) is the PostgreSQL package's own, root/`postgres`-owned directory.
