"""Is the PostgreSQL Conversation store deployable under uv + systemd? — M8-7-5 (ADR-016/017).

A readiness *review*, not an activation: ADR-016 A-6 stays Open. Since M11-5-10 the code admits
`production` (`POSTGRES_ENVIRONMENTS`) under extra conditions, pinned in
`test_postgres_production_guard.py`; the approval itself is not in the code. What is checked here
is what can be checked without the operating database:

    static     the unit file and the settings the operator edits agree with the code and the
               ADRs (one worker, restart contract, stop timeout, documented variable names).
    processes  real uvicorn servers: an unreachable or silent database and a drifted schema
               stop start-up before anything listens; a runtime role with DML rights only is
               enough to serve, recover and run the operator tool, and cannot change the
               schema; nothing secret reaches a log.
    systemd    a real (user-level, transient) unit carrying the restart directives of
               `deploy/systemd/dask.service.in`: clean stop, a second instance, SIGKILL and a
               lost lock, with systemd — not the test — doing the restarting.

The transient units are named `dask-m875-*` and live in the *user* manager. The operating
`dask.service` is never started, stopped or reloaded. Needs `DASK_TEST_DATABASE_URL`; the
systemd tests are skipped where no user manager is reachable.
"""

from __future__ import annotations

import json
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import httpx
import pytest

from dask.composition_root import Settings, load_settings
from dask.composition_root.config import POSTGRES_ENVIRONMENTS
from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import requires_postgres
from tests_app.test_admin_recover_turn_ops import Cli
from tests_app.test_m2_e2e import headers, pdftotext  # noqa: F401
from tests_app.test_postgres_api_integration import (
    TcpProxy,
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    connections_of_service,
    pg,  # noqa: F401
)
from tests_app.test_postgres_connection_failure_e2e import LOCK_EXIT, FAST, asynchronously, wait_exit
from tests_app.test_postgres_crash_recovery import CHILD_PASSWORD
from tests_app.test_postgres_crash_recovery_e2e import (  # noqa: F401
    SERVER,
    Gate,
    Live,
    child_url,
    free_port,
    launch,
    lock_is_free,
    role_rows,
)
from tests_app.test_postgres_instance_lock import (
    instance_lock_holder_pid,
    strand,
    terminate_lock_backend,
    turn_row,
    wait_for,
)
from tests_app.test_postgres_restart_persistence import dump
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
UNIT = (ROOT / "deploy" / "systemd" / "dask.service.in").read_text(encoding="utf-8")
ADR_016 = (ROOT / "docs" / "adr" / "ADR-016-postgresql-conversation-persistence.md").read_text(encoding="utf-8")


def directive(name: str) -> list[str]:
    return re.findall(rf"^{name}=(.*)$", UNIT, flags=re.MULTILINE)


def seconds(value: str) -> float:
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(s|min|ms)?", value.strip())
    assert match, f"unparsable duration: {value!r}"
    factor = {"s": 1, "min": 60, "ms": 0.001, None: 1}[match.group(2)]
    return float(match.group(1)) * factor


# ------------------------------------------------------------------- static contract


def test_the_unit_runs_exactly_one_worker_bound_to_loopback() -> None:
    (exec_start,) = directive("ExecStart")
    assert re.findall(r"--workers (\d+)", exec_start) == ["1"], "the instance lock admits one process"
    assert "--host 127.0.0.1" in exec_start and "--factory" in exec_start
    assert "--reload" not in exec_start and "--workers 2" not in exec_start
    assert directive("ExecStartPre") and "preflight.py" in directive("ExecStartPre")[0]
    assert directive("EnvironmentFile") == ["/etc/dask/dask.env"]


def test_the_restart_contract_is_what_the_lock_and_the_recovery_assume() -> None:
    assert directive("Restart") == ["on-failure"]
    for name in ("SuccessExitStatus", "RestartPreventExitStatus", "RestartForceExitStatus", "StartLimitBurst",
                 "StartLimitIntervalSec"):
        assert directive(name) == [], f"{name} would change what exit 75 or a refused start means"
    # systemd's default start limit is 5 starts per 10 s. A refused second instance retries at
    # RestartSec; it must never exhaust that limit, or the unit would stay failed after the
    # first instance stops instead of taking over.
    assert seconds(directive("RestartSec")[0]) >= 2.5
    assert directive("KillSignal") == ["SIGTERM"]


def test_the_stop_timeout_outlasts_the_longest_request() -> None:
    # A graceful SIGTERM waits for requests in flight; the longest an AI call may run is the
    # generation timeout. The stop timeout must exceed it by a clear margin or systemd SIGKILLs
    # a draining server (the data stays correct — the claim token — but turns are left PROCESSING).
    stop = seconds(directive("TimeoutStopSec")[0])
    assert stop >= Settings().generation_timeout_seconds + 30


def test_the_database_settings_have_the_documented_names_and_defaults() -> None:
    rows = dict(re.findall(r"^\| `(DASK_DATABASE_[A-Z_]+)` \| ([^|\s]+)", ADR_016, flags=re.MULTILINE))
    defaults = Settings()
    expected = {
        "DASK_DATABASE_POOL_SIZE": defaults.database_pool_size,
        "DASK_DATABASE_MAX_OVERFLOW": defaults.database_max_overflow,
        "DASK_DATABASE_POOL_TIMEOUT_SECONDS": defaults.database_pool_timeout_seconds,
        "DASK_DATABASE_CONNECT_TIMEOUT_SECONDS": defaults.database_connect_timeout_seconds,
        "DASK_DATABASE_LOCK_TIMEOUT_MS": defaults.database_lock_timeout_ms,
        "DASK_DATABASE_STATEMENT_TIMEOUT_MS": defaults.database_statement_timeout_ms,
    }
    for name, value in expected.items():
        assert name in rows, f"{name} is not documented in ADR-016 §10.2"
        assert float(rows[name]) == float(value), (name, rows[name], value)
    # ... and the variable the operator sets is the one load_settings reads.
    environ = {
        "DASK_ENVIRONMENT": "test",
        "DASK_CONVERSATION_STORE": "postgres",
        "DASK_DATABASE_URL": "postgresql+psycopg://u@h/db_test",
        "DASK_DATABASE_POOL_SIZE": "7",
        "DASK_DATABASE_MAX_OVERFLOW": "1",
        "DASK_DATABASE_POOL_TIMEOUT_SECONDS": "3",
        "DASK_DATABASE_CONNECT_TIMEOUT_SECONDS": "4",
        "DASK_DATABASE_LOCK_TIMEOUT_MS": "1234",
        "DASK_DATABASE_STATEMENT_TIMEOUT_MS": "5678",
    }
    loaded = load_settings(environ)
    assert (loaded.database_pool_size, loaded.database_max_overflow, loaded.database_pool_timeout_seconds) == (7, 1, 3)
    assert (loaded.database_connect_timeout_seconds, loaded.database_lock_timeout_ms) == (4, 1234)
    assert loaded.database_statement_timeout_ms == 5678


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", ""])
def test_a_nonsense_timeout_cannot_be_configured_into_waiting_forever(value: str) -> None:
    # PostgreSQL reads 0 as "no limit" for lock_timeout / statement_timeout, libpq for connect_timeout.
    base = {"DASK_ENVIRONMENT": "test", "DASK_CONVERSATION_STORE": "postgres",
            "DASK_DATABASE_URL": "postgresql+psycopg://u@h/db_test"}
    for name in ("DASK_DATABASE_LOCK_TIMEOUT_MS", "DASK_DATABASE_STATEMENT_TIMEOUT_MS",
                 "DASK_DATABASE_CONNECT_TIMEOUT_SECONDS", "DASK_DATABASE_POOL_TIMEOUT_SECONDS"):
        if value == "":
            continue  # an empty value is "unset" to load_settings
        with pytest.raises(ValueError):
            load_settings({**base, name: value})


def test_only_the_psycopg_direct_url_form_is_accepted_and_the_url_is_never_echoed() -> None:
    secret = "s3cret-pw-9911"
    for url in (f"postgresql://u:{secret}@h/db_test", f"postgres://u:{secret}@h/db_test",
                f"postgresql+asyncpg://u:{secret}@h/db_test"):
        with pytest.raises(ValueError) as caught:
            load_settings({"DASK_ENVIRONMENT": "test", "DASK_CONVERSATION_STORE": "postgres",
                           "DASK_DATABASE_URL": url})
        assert secret not in str(caught.value) and "u:" not in str(caught.value)
    assert secret not in repr(Settings(conversation_store="postgres", environment="test",
                                       database_url=f"postgresql+psycopg://u:{secret}@h/db_test"))


READINESS = ROOT / "deploy" / "postgres-activation-readiness.md"


def test_the_readiness_review_cites_tests_that_exist_and_does_not_claim_activation() -> None:
    text = READINESS.read_text(encoding="utf-8")
    sources = "\n".join(path.read_text(encoding="utf-8") for path in (ROOT / "tests_app").glob("test_*.py"))
    names = set(re.findall(r"def (test_\w+)", sources))
    names |= {path.stem for path in (ROOT / "tests_app").glob("test_*.py")}  # a module may be named too
    cited = re.findall(r"(test_\w+?)(…)?(?=[`\s:)(,]|$)", text)
    assert len(cited) >= 15, "the evidence table lost its test references"
    for name, truncated in cited:
        found = any(n.startswith(name) for n in names) if truncated else name in names
        assert found, f"the review cites {name}{'…' if truncated else ''}, which does not exist"
    # It reviews; it does not approve. A-6 stays Open and its blockers stay marked.
    assert "**Open**" in text and "BLOCKED" in text and "OPEN" in text
    adr = (ROOT / "docs" / "adr" / "ADR-016-postgresql-conversation-persistence.md").read_text(encoding="utf-8")
    assert re.search(r"\| \*\*A-6\*\* \|[^\n]*\*\*Open\*\*", adr), "ADR-016 A-6 is no longer Open"
    # Since M11-5-10 the code *admits* production, under conditions; the approval is still not given.
    assert POSTGRES_ENVIRONMENTS == ("local", "test", "production")


def test_the_env_example_lists_every_database_variable_with_the_code_default() -> None:
    example = (ROOT / "deploy" / "dask.env.example").read_text(encoding="utf-8")
    defaults = Settings()
    expected = {
        "DASK_DATABASE_POOL_SIZE": defaults.database_pool_size,
        "DASK_DATABASE_MAX_OVERFLOW": defaults.database_max_overflow,
        "DASK_DATABASE_POOL_TIMEOUT_SECONDS": defaults.database_pool_timeout_seconds,
        "DASK_DATABASE_CONNECT_TIMEOUT_SECONDS": defaults.database_connect_timeout_seconds,
        "DASK_DATABASE_LOCK_TIMEOUT_MS": defaults.database_lock_timeout_ms,
        "DASK_DATABASE_STATEMENT_TIMEOUT_MS": defaults.database_statement_timeout_ms,
    }
    listed = dict(re.findall(r"^# (DASK_DATABASE_[A-Z_]+)=(\S+)$", example, flags=re.MULTILINE))
    for name, value in expected.items():
        assert name in listed, f"{name} is not in deploy/dask.env.example"
        assert float(listed[name]) == float(value), (name, listed[name], value)
    # Nothing in the example may switch the store on: every database line stays a comment.
    active = [ln for ln in example.splitlines() if ln.startswith("DASK_DATABASE") or ln.startswith("DASK_CONVERSATION")]
    assert active == []
    assert "until the Crash Recovery decision" not in example, "stale: that decision is made (ADR-017)"
    assert "PgBouncer" in example and "direct" in example


def test_every_extra_a6_condition_of_adr_017_has_a_row_in_the_checklist() -> None:
    adr = (ROOT / "docs" / "adr" / "ADR-017-conversation-turn-crash-recovery.md").read_text(encoding="utf-8")
    section = adr[adr.index("## 10.10"):]
    review = READINESS.read_text(encoding="utf-8")
    pairs = {  # ADR-017 §10.10 wording -> the word the checklist must use for it
        "운영 런북": "runbook",
        "DB 계정·권한 보호": "Database accounts",
        "풀러 금지와 직접 연결 확인": "Direct PostgreSQL connection",
        "롤링·blue/green 배포 금지": "Rolling / blue-green",
        "서버 keepalive·`idle_session_timeout` 확인": "idle_session_timeout",
        "운영 DB에서의 세션 advisory lock 동작 확인": "advisory lock works on the operating DB",
    }
    for adr_wording, in_review in pairs.items():
        assert adr_wording in section, f"ADR-017 §10.10 no longer says {adr_wording!r}; update the checklist"
        assert in_review.lower() in review.lower(), f"the checklist has no row for {adr_wording!r}"


def test_the_deploy_readme_describes_the_operating_marker_as_adr_016_does() -> None:
    readme = " ".join((ROOT / "deploy" / "README.md").read_text(encoding="utf-8").split())
    assert "never be given a `local` or `test` marker" in readme
    assert "explicit `production` marker" in readme


def test_the_deploy_readme_points_to_the_readiness_review() -> None:
    assert "postgres-activation-readiness.md" in (ROOT / "deploy" / "README.md").read_text(encoding="utf-8")


# ------------------------------------------ B, C: a start that must not happen (real processes)


@requires_postgres
def test_an_unreachable_database_stops_the_server_before_it_listens(pdftotext, pg, launch) -> None:
    dead = free_port()  # nothing listens there
    server = launch(pg, db_port=dead)
    code = server.wait_refused(timeout=60)
    log = server.stderr()
    assert code != 0, "a supervisor must see a failed start"
    assert CHILD_PASSWORD not in log and f":{dead}" not in log and "postgresql+psycopg" not in log
    assert instance_lock_holder_pid(pg) is None


@requires_postgres
def test_a_database_that_accepts_but_never_answers_stops_start_up_within_the_connect_timeout(
    pdftotext, pg, launch
) -> None:
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.blackhole()
    try:
        started = time.monotonic()
        server = launch(pg, db_port=proxy.port)
        code = server.wait_refused(timeout=90)
        took = time.monotonic() - started
        log = server.stderr()
    finally:
        proxy.stop()
    assert code != 0 and took < 60, f"start-up hung for {took:.0f}s on a silent database"
    assert CHILD_PASSWORD not in log and "postgresql+psycopg" not in log


def _rename_column(pg, undo: bool) -> None:
    src, dst = ("claim_tok", "claim_token") if undo else ("claim_token", "claim_tok")
    with pg.begin() as connection:
        connection.exec_driver_sql(f"ALTER TABLE turns RENAME COLUMN {src} TO {dst}")


def _head() -> str:
    from tests_app import pg_support

    return pg_support.head_revision()


def _revision(pg, value: str) -> None:
    with pg.begin() as connection:
        connection.exec_driver_sql(f"UPDATE alembic_version SET version_num = '{value}'")


def _marker(pg, value: str | None) -> None:
    from tests_app import pg_support

    pg_support.mark_database(pg, value)


DRIFTS = {
    "unsupported revision": (lambda pg: _revision(pg, "0000"), lambda pg: _revision(pg, _head())),
    "renamed column": (lambda pg: _rename_column(pg, False), lambda pg: _rename_column(pg, True)),
    "no environment marker": (lambda pg: _marker(pg, None), lambda pg: _marker(pg, "test")),
}


@requires_postgres
@pytest.mark.parametrize("drift", list(DRIFTS))
def test_a_drifted_database_stops_the_server_before_it_listens_locks_or_recovers(
    pdftotext, pg, launch, drift: str
) -> None:
    strand(pg, "c-keep", "t-keep", "tok-keep")  # a PROCESSING turn that must stay exactly as it is
    before = dump(pg, "c-keep")
    apply, undo = DRIFTS[drift]
    apply(pg)
    try:
        server = launch(pg)
        code = server.wait_refused(timeout=60)
        log = server.stderr()
        holder = instance_lock_holder_pid(pg)
        assert code != 0
        assert CHILD_PASSWORD not in log and "postgresql+psycopg" not in log and "tok-keep" not in log
        assert holder is None, "a refused database must not even be locked"
    finally:
        undo(pg)
    assert turn_row(pg, "c-keep", "t-keep") == ("PROCESSING", "tok-keep"), "a refused start recovered a turn"
    assert dump(pg, "c-keep") == before
    # Data is preserved, and the repaired database starts and recovers as usual.
    launch(pg).wait_serving()
    assert turn_row(pg, "c-keep", "t-keep") == ("FAILED", None)


# ------------------------------------- runtime role: DML only, enough to serve and to recover

ROLE = "dask_app_m875"
TABLES = (
    "conversations", "messages", "turns", "citation_snapshots", "structured_result_snapshots",
)


def _create_runtime_role(pg) -> None:
    database = pg.url.database
    with pg.begin() as connection:
        connection.exec_driver_sql(f"CREATE ROLE {ROLE} LOGIN")
        connection.exec_driver_sql(f'GRANT CONNECT ON DATABASE "{database}" TO {ROLE}')
        connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {ROLE}")
        connection.exec_driver_sql(f"GRANT SELECT, INSERT, UPDATE, DELETE ON {', '.join(TABLES)} TO {ROLE}")
        connection.exec_driver_sql(f"GRANT SELECT ON alembic_version TO {ROLE}")


def _drop_runtime_role(pg) -> None:
    with pg.begin() as connection:
        connection.exec_driver_sql(f"DROP OWNED BY {ROLE}")
        connection.exec_driver_sql(f"DROP ROLE IF EXISTS {ROLE}")


def _as_role_cannot(pg, statement: str) -> str:
    from sqlalchemy import create_engine
    from sqlalchemy.exc import DBAPIError

    engine = create_engine(child_url(pg, db_user=ROLE))
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(statement)
    except DBAPIError as error:
        return getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", "?")
    finally:
        engine.dispose()
    raise AssertionError(f"the runtime role was allowed to run: {statement}")


@requires_postgres
def test_a_dml_only_role_can_serve_recover_and_run_the_operator_tool_but_not_change_the_schema(
    pdftotext, pg, launch
) -> None:
    gate: Gate = launch.gate
    _create_runtime_role(pg)
    try:
        # Serves: start-up verification (marker, catalog), the lock, recovery and the API.
        first = launch(pg, db_user=ROLE).wait_serving()
        first.register_document()
        cid = first.new_conversation()
        turn = new_turn_id()
        answered = first.chat(cid, turn)
        assert answered.status_code == 200, answered.text
        assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]
        assert instance_lock_holder_pid(pg) is not None

        # Recovers: a stranded turn left by a killed server of the same role.
        gate.hold()
        stranded = new_turn_id()
        request, _ = asynchronously(lambda: first.chat(cid, stranded, "second question"))
        assert gate.wait_reached()
        assert first.stop(signal.SIGKILL) == -signal.SIGKILL
        request.join(timeout=30)
        gate.release()
        assert lock_is_free(pg)
        assert turn_row(pg, cid, stranded)[0] == "PROCESSING"
        second = launch(pg, db_user=ROLE).wait_serving()
        assert turn_row(pg, cid, stranded) == ("FAILED", None)
        second.register_document()
        assert second.chat(cid, stranded, "second question").status_code == 200

        # Operator tool (R1) under the same role: dry run and execute, on a third stranded turn.
        gate.hold()
        third = new_turn_id()
        request, _ = asynchronously(lambda: second.chat(cid, third, "third question"))
        assert gate.wait_reached()
        status, token = turn_row(pg, cid, third)
        assert status == "PROCESSING"
        assert second.stop(signal.SIGKILL) == -signal.SIGKILL
        request.join(timeout=30)
        gate.release()
        assert lock_is_free(pg)
        cli = Cli(pg)
        cli.env["DASK_DATABASE_URL"] = child_url(pg, db_user=ROLE)
        code, report, _ = cli(cid, third)
        assert code == 0 and report["outcome"] == "DRY_RUN"
        code, report, _ = cli.execute(cid, third, report["claim_fingerprint"])
        assert code == 0 and report["outcome"] == "RELEASED"
        assert turn_row(pg, cid, third) == ("FAILED", None) and token not in json.dumps(report)

        # Cannot change the schema or the revision (SQLSTATE 42501 insufficient_privilege).
        for statement in (
            "DROP TABLE turns",
            "TRUNCATE messages",
            "ALTER TABLE turns ADD COLUMN x integer",
            "CREATE TABLE intruder (id integer)",
            "UPDATE alembic_version SET version_num = '0000'",
            "DELETE FROM alembic_version",
            "ALTER DATABASE %s SET dask.environment = 'production'" % f'"{pg.url.database}"',
        ):
            assert _as_role_cannot(pg, statement) == "42501", statement
    finally:
        _drop_runtime_role(pg)


# ------------------------------------------------------ nothing secret reaches a log


class Capture:
    """Reads a server's stdout and stderr as they are written, so a chatty log can never fill the pipe."""

    def __init__(self, live: Live) -> None:
        self.lines: list[str] = []
        self.threads = [
            threading.Thread(target=self._drain, args=(stream,), daemon=True)
            for stream in (live.process.stdout, live.process.stderr)
        ]
        for thread in self.threads:
            thread.start()

    def _drain(self, stream) -> None:
        for line in stream:
            self.lines.append(line)

    def text(self) -> str:
        for thread in self.threads:
            thread.join(timeout=10)
        return "".join(self.lines)


@requires_postgres
def test_no_log_line_of_a_server_carries_a_credential_a_claim_token_a_question_or_the_database_address(
    pdftotext, pg, launch
) -> None:
    gate: Gate = launch.gate
    question = "SENTINEL-QUESTION-6f2a dormitory curfew"
    tokens: list[str] = []

    first = launch(pg, log_level="DEBUG").wait_serving()
    first_log = Capture(first)
    first.register_document()
    cid = first.new_conversation()
    turn = new_turn_id()
    assert first.chat(cid, new_turn_id(), question).status_code == 200
    gate.hold()
    request, _ = asynchronously(lambda: first.chat(cid, turn, question))
    assert gate.wait_reached()
    tokens.append(turn_row(pg, cid, turn)[1])
    first.process.send_signal(signal.SIGKILL)
    first.process.wait(timeout=30)
    request.join(timeout=30)

    gate.release()
    second = launch(pg, log_level="DEBUG", lock_timing=FAST).wait_serving()  # recovers `turn`
    second_log = Capture(second)
    second.register_document()
    gate.hold()
    request, _ = asynchronously(lambda: second.chat(cid, turn, question))
    assert gate.wait_reached()
    tokens.append(turn_row(pg, cid, turn)[1])
    gate.release()
    request.join(timeout=60)
    assert second.chat("conv_unknown", new_turn_id(), question).status_code == 404
    terminate_lock_backend(pg)  # lock loss: the loss path logs too
    assert wait_exit(second, timeout=40) == LOCK_EXIT

    output = first_log.text() + second_log.text()
    assert "orphaned PROCESSING turns failed at start-up" in output, "the scan must see the recovery log"
    assert "instance lock lost" in output, "the scan must see the lock-loss log"
    assert len(tokens) == 2 and all(tokens) and tokens[0] != tokens[1]
    forbidden = [CHILD_PASSWORD, "SENTINEL-QUESTION-6f2a", "postgresql+psycopg", pg.url.database,
                 f":{pg.url.port}", *tokens]
    for secret in forbidden:
        assert secret not in output, f"{secret!r} reached a log"


# ------------------------------------------------------ real systemd (user manager)


def _systemd_available() -> bool:
    if not shutil.which("systemd-run") or not shutil.which("systemctl"):
        return False
    done = subprocess.run(["systemctl", "--user", "is-system-running"], capture_output=True, text=True)
    return done.stdout.strip() in ("running", "degraded")


requires_systemd = pytest.mark.skipif(not _systemd_available(), reason="no reachable systemd user manager")


class Unit:
    """A transient *user* unit that runs the test server under the restart directives of the real unit.

    Restart, KillSignal and TimeoutStopSec are parsed from `dask.service.in`; only RestartSec is
    shortened (production: 15 s), which changes how long a test waits, not what systemd does.
    """

    def __init__(self, pg_engine, gate: Gate, *, restart_sec: float = 2.0) -> None:
        self.name = f"dask-m875-{uuid.uuid4().hex[:8]}"
        self.port = free_port()
        config = {
            "url": child_url(pg_engine),
            "log_level": None,
            "lock_timing": FAST,
            "root": str(ROOT),
            "src": str(ROOT / "src"),
            "port": self.port,
            "gate": str(gate.directory),
            "lock_timeout_ms": 5000,
        }
        properties = {
            "Restart": directive("Restart")[0],
            "RestartSec": f"{restart_sec}s",
            "KillSignal": directive("KillSignal")[0],
            "TimeoutStopSec": directive("TimeoutStopSec")[0],
        }
        command = ["systemd-run", "--user", "--quiet", "--collect", f"--unit={self.name}",
                   f"--working-directory={ROOT}"]
        for key, value in properties.items():
            command += ["-p", f"{key}={value}"]
        command += [sys.executable, "-I", "-c", SERVER, json.dumps(config)]
        subprocess.run(command, check=True, capture_output=True, text=True, timeout=30)

    def show(self, *names: str) -> dict[str, str]:
        done = subprocess.run(["systemctl", "--user", "show", self.name, *[f"-p{n}" for n in names]],
                              capture_output=True, text=True, timeout=30)
        return dict(line.split("=", 1) for line in done.stdout.splitlines() if "=" in line)

    @property
    def main_pid(self) -> int:
        return int(self.show("MainPID")["MainPID"])

    def health(self) -> int | None:
        try:
            return httpx.get(f"http://127.0.0.1:{self.port}/health", timeout=1).status_code
        except httpx.TransportError:
            return None

    def wait_healthy(self, timeout: float = 90) -> "Unit":
        assert wait_for(lambda: self.health() == 200, timeout=timeout, interval=0.1), self.show(
            "ActiveState", "SubState", "Result", "ExecMainStatus", "NRestarts")
        return self

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=30, headers=TEST_ADMIN_HEADER)

    def kill(self, sig: str) -> None:
        subprocess.run(["systemctl", "--user", "kill", f"--signal={sig}", "--kill-who=main", self.name],
                       check=True, capture_output=True, timeout=30)

    def stop(self) -> None:
        subprocess.run(["systemctl", "--user", "stop", self.name], capture_output=True, timeout=150)
        subprocess.run(["systemctl", "--user", "reset-failed", self.name], capture_output=True, timeout=30)


@pytest.fixture
def units(tmp_path):
    started: list[Unit] = []
    gate = Gate(tmp_path / "gate")

    def start(pg_engine, **options) -> Unit:
        unit = Unit(pg_engine, gate, **options)
        started.append(unit)
        return unit

    start.gate = gate
    yield start
    for unit in started:
        unit.stop()


def register(client: httpx.Client) -> None:
    from tests_app.test_m2_e2e import CURFEW

    response = client.post("/api/v1/documents", data={"title": CURFEW["title"]},
                           files={"file": (CURFEW["source_name"], CURFEW["content"], "application/pdf")})
    assert response.status_code == 201, response.text


def chat(client: httpx.Client, cid: str, turn: str) -> httpx.Response:
    return client.post("/api/v1/chat", headers=headers(),
                       json={"conversation_id": cid, "turn_id": turn, "query": "dormitory curfew"})


@requires_postgres
@requires_systemd
def test_systemd_a_clean_stop_releases_the_lock_and_is_not_restarted(pdftotext, pg, units) -> None:
    unit = units(pg).wait_healthy()
    pid = unit.main_pid
    assert instance_lock_holder_pid(pg) is not None

    started = time.monotonic()
    unit.stop()  # systemctl stop: SIGTERM, graceful shutdown
    assert time.monotonic() - started < 30, "a clean stop took long enough to risk TimeoutStopSec"
    assert lock_is_free(pg) and wait_for(lambda: connections_of_service(pg) == 0)
    assert unit.show("ActiveState")["ActiveState"] == "inactive"

    # An external SIGTERM to the main process (not via systemctl) is also a clean stop for
    # Restart=on-failure: the supervisor must not bring the server back.
    again = units(pg).wait_healthy()
    again.kill("SIGTERM")
    assert wait_for(lambda: again.show("ActiveState")["ActiveState"] == "inactive", timeout=40)
    time.sleep(3)  # longer than RestartSec
    assert again.show("ActiveState")["ActiveState"] == "inactive" and again.health() is None
    assert lock_is_free(pg) and pid != again.main_pid


@requires_postgres
@requires_systemd
def test_systemd_a_second_instance_never_serves_and_takes_over_when_the_first_stops(
    pdftotext, pg, units
) -> None:
    first = units(pg).wait_healthy()
    holder = instance_lock_holder_pid(pg)
    assert holder is not None
    strand(pg, "c-live", "t-live", "tok-live")  # the first instance's turn: not an orphan

    second = units(pg)
    assert wait_for(lambda: int(second.show("NRestarts")["NRestarts"]) >= 1, timeout=60), second.show(
        "ActiveState", "SubState", "Result", "NRestarts")
    # Refused and restarted by the supervisor, repeatedly — but never listening, and nothing disturbed.
    assert second.health() is None
    assert instance_lock_holder_pid(pg) == holder and first.health() == 200
    assert turn_row(pg, "c-live", "t-live") == ("PROCESSING", "tok-live"), "a refused start recovered a live turn"

    first.stop()
    second.wait_healthy(timeout=90)  # the retrying instance takes the lock the moment it is free
    assert instance_lock_holder_pid(pg) not in (None, holder)
    assert turn_row(pg, "c-live", "t-live") == ("FAILED", None), "its start-up recovery ran before serving"


@requires_postgres
@requires_systemd
def test_systemd_restarts_a_sigkilled_server_and_start_up_recovery_precedes_serving(
    pdftotext, pg, units
) -> None:
    gate: Gate = units.gate
    unit = units(pg, restart_sec=3.0).wait_healthy()
    old_pid = unit.main_pid
    with unit.client() as client:
        register(client)
        cid = client.post("/api/v1/conversations", headers=headers()).json()["conversation_id"]
        turn = new_turn_id()
        gate.hold()
        request, outcome = asynchronously(lambda: chat(client, cid, turn))
        assert gate.wait_reached()
        status, token = turn_row(pg, cid, turn)
        assert status == "PROCESSING" and token

        unit.kill("SIGKILL")
        request.join(timeout=30)
        gate.release()
        assert "error" in outcome, "the in-flight request must end in a transport error"
        # systemd's own account of what happened, before it restarts the unit.
        assert wait_for(lambda: unit.show("SubState")["SubState"] == "auto-restart", timeout=20)
        shown = unit.show("Result", "ExecMainStatus", "ExecMainCode")
        assert shown["Result"] == "signal" and shown["ExecMainStatus"] == "9", shown

    unit.wait_healthy(timeout=90)
    assert unit.main_pid not in (0, old_pid) and unit.show("NRestarts")["NRestarts"] == "1"
    # The first moment the server answers, the orphan is already failed (recovery precedes serving).
    assert turn_row(pg, cid, turn) == ("FAILED", None)
    with unit.client() as client:
        register(client)
        retry = chat(client, cid, turn)
    assert retry.status_code == 200, retry.text
    assert turn_row(pg, cid, turn) == ("COMPLETED", None)
    assert [role for role, _ in role_rows(pg, cid)] == ["USER", "ASSISTANT"]


@requires_postgres
@requires_systemd
def test_systemd_restarts_a_server_that_lost_its_lock_on_exit_status_75(pdftotext, pg, units) -> None:
    unit = units(pg, restart_sec=3.0).wait_healthy()
    old_pid = unit.main_pid
    strand(pg, "c-live", "t-live", "tok-live")

    terminate_lock_backend(pg)  # the lock session ends on the server side
    assert wait_for(lambda: unit.show("SubState")["SubState"] == "auto-restart", timeout=40), unit.show(
        "ActiveState", "SubState", "Result", "ExecMainStatus")
    shown = unit.show("Result", "ExecMainStatus", "ExecMainCode")
    assert shown["Result"] == "exit-code" and shown["ExecMainStatus"] == str(LOCK_EXIT), shown
    assert unit.health() is None, "while systemd waits to restart it, nothing answers"

    unit.wait_healthy(timeout=90)
    assert unit.main_pid not in (0, old_pid) and unit.show("NRestarts")["NRestarts"] == "1"
    assert instance_lock_holder_pid(pg) is not None
    assert turn_row(pg, "c-live", "t-live") == ("FAILED", None), "the new process recovered the old one's turn"
