"""Crash recovery with real processes — ADR-017 (R2′), M8-6. Formerly the "gap" reproduction.

`test_postgres_crash_recovery_gap.py` recorded the problem with `KNOWN GAP` assertions: a
SIGKILLed server left its turn PROCESSING and every retry of that `turn_id` answered 409
for ever. Those assertions are replaced here by the decided behaviour, on the same
reproductions:

    a server process claims a turn, starts the AI call and is SIGKILLed. The next
    process on the same database fails the orphaned turn before it accepts a request;
    the same `turn_id` is then retried with its own question, answered once, and stored
    once.

What only a real process can show lives here too: a second instance that is refused
while the first one lives, the first one's death releasing the lock, a lost lock ending
a listening uvicorn process with a status code systemd restarts on, and SIGTERM
releasing the lock. In-process behaviour (order, rollback, the gate, the monitor) is in
`test_postgres_instance_lock.py`.

One limit stays pinned, not hidden (ADR-017 §10): a process that **lives** through a
database fault between claim and completion still holds a PROCESSING turn until it is
restarted or the operator tool releases it (`test_admin_recover_turn.py`). Nothing here
heals a live process; nothing here claims it does.

Needs `DASK_TEST_DATABASE_URL`; the child processes connect to the same disposable test
database and never to anything else.
"""

from __future__ import annotations

import json
import signal
import socket
import subprocess
import sys
import textwrap
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from tests_app.pg_support import requires_postgres
from tests_app.test_api_v1 import ScriptedLLM
from tests_app.test_m2_e2e import (  # noqa: F401
    CURFEW,
    e2e_settings,
    headers,
    pdftotext,
    providers,
    start_conversation,
)
from tests_app.test_postgres_api_integration import (
    TcpProxy,
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    assert_error_code,
    chat,
    count,
    make_settings,
    messages_of,
    pg,  # noqa: F401
    ready,
    running,
    served,
    url_with_password,
)
from tests_app.test_postgres_instance_lock import strand, terminate_lock_backend, turn_row, wait_for
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]

# The child builds the real application over the test database. Its only fake is
# the LLM: on the first generation call it kills its own process, which is as close
# to "the server crashed mid-request" as a test can get without a debugger.
CRASH_CHILD = textwrap.dedent(
    """
    import json, os, signal, sys
    sys.path[:0] = [sys.argv[2], sys.argv[3]]  # -I ignores PYTHONPATH
    from fastapi.testclient import TestClient
    from dask.api import app as app_module
    from dask.api.app import create_openai_app
    from dask.composition_root import wiring
    from tests_app.conftest import TEST_ADMIN_HEADER
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
    from tests_app.test_m2_e2e import CURFEW, e2e_settings, headers, register

    class KilledMidRequest(ScriptedLLM):
        def generate(self, prompt):
            os.kill(os.getpid(), signal.SIGKILL)

    url = sys.argv[1]
    wiring.build_embedding = lambda settings: HashEmbedding()
    app_module.build_openai_llm = lambda settings: KilledMidRequest()
    settings = e2e_settings(conversation_store="postgres", database_url=url)
    with TestClient(create_openai_app(settings), raise_server_exceptions=False) as client:
        client.headers.update(TEST_ADMIN_HEADER)
        assert register(client, CURFEW).status_code == 201
        owner = headers()
        conversation_id = client.post("/api/v1/conversations", headers=owner).json()["conversation_id"]
        print(json.dumps({"conversation_id": conversation_id, "turn_id": "turn-crashed"}), flush=True)
        client.post(
            "/api/v1/chat",
            headers=owner,
            json={"conversation_id": conversation_id, "turn_id": "turn-crashed", "query": "dormitory curfew"},
        )
    sys.exit("unreachable: the process should have been killed during the AI call")
    """
)

# A real uvicorn process serving the real application: the listening socket exists only
# after the application factory returned, i.e. after the instance lock was taken and the
# start-up recovery finished. `fast` shortens the lock checks so a test need not wait for
# the production interval; the exit path it exercises is the production one (`os._exit`).
SERVE_CHILD = textwrap.dedent(
    """
    import sys
    sys.path[:0] = [sys.argv[2], sys.argv[3]]
    import uvicorn
    from dask.api import app as app_module
    from dask.api.app import create_openai_app
    from dask.composition_root import wiring
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
    from tests_app.test_m2_e2e import e2e_settings

    url, port, fast = sys.argv[1], int(sys.argv[4]), sys.argv[5] == "fast"
    wiring.build_embedding = lambda settings: HashEmbedding()
    app_module.build_openai_llm = lambda settings: ScriptedLLM()
    if fast:
        wiring.INSTANCE_LOCK_CHECK_INTERVAL_SECONDS = 0.2
        wiring.INSTANCE_LOCK_LOSS_GRACE_SECONDS = 0.5
    settings = e2e_settings(conversation_store="postgres", database_url=url)
    uvicorn.run(lambda: create_openai_app(settings), factory=True, host="127.0.0.1", port=port,
                log_level="warning")
    """
)

CHILD_PASSWORD = "child-pw"


def crash_a_server_mid_request(admin_engine) -> dict:
    child = subprocess.Popen(
        [
            sys.executable, "-I", "-c", CRASH_CHILD,
            url_with_password(admin_engine, CHILD_PASSWORD), str(ROOT), str(ROOT / "src"),
        ],
        cwd=ROOT,
        env={"PATH": "/usr/bin:/bin"},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = child.stdout.readline()
        assert line, f"the child never reported a conversation: {child.stderr.read()[-2000:]}"
        ids = json.loads(line)
        child.wait(timeout=60)
    finally:
        if child.poll() is None:
            child.kill()
    assert child.returncode == -9, (
        f"the child was meant to die by SIGKILL, exit={child.returncode}: {child.stderr.read()[-2000:]}"
    )
    return ids


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Server:
    """A uvicorn child process on the test database."""

    def __init__(self, admin_engine, *, fast: bool = False) -> None:
        self.port = free_port()
        self.process = subprocess.Popen(
            [
                sys.executable, "-I", "-c", SERVE_CHILD,
                url_with_password(admin_engine, CHILD_PASSWORD), str(ROOT), str(ROOT / "src"),
                str(self.port), "fast" if fast else "slow",
            ],
            cwd=ROOT,
            env={"PATH": "/usr/bin:/bin"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def health(self) -> int | None:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/health", timeout=1) as response:
                return response.status
        except urllib.error.HTTPError as error:
            return error.code
        except (urllib.error.URLError, OSError):
            return None

    def wait_serving(self, timeout: float = 90) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(f"the server exited ({self.process.returncode}): {self.stderr()}")
            if self.health() == 200:
                return
            time.sleep(0.1)
        raise AssertionError(f"the server never became healthy: {self.stderr()}")

    def wait_exit(self, timeout: float = 90) -> int:
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            raise AssertionError("the server did not exit")

    def stderr(self) -> str:
        if self.process.poll() is None:
            return "<still running>"
        return self.process.stderr.read()

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=30)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None:
                stream.close()


@pytest.fixture
def servers():
    started: list[Server] = []

    def start(admin_engine, **options) -> Server:
        server = Server(admin_engine, **options)
        started.append(server)
        return server

    yield start
    for server in started:
        server.stop()


# ----------------------------------------------------- the crash and the restart


@requires_postgres
def test_a_killed_server_is_recovered_by_the_next_start_and_the_same_turn_is_retried_once(
    pdftotext, providers, pg
) -> None:
    ids = crash_a_server_mid_request(pg)
    cid, turn = ids["conversation_id"], ids["turn_id"]

    # 1. What the dead process left behind (verified in the database, not assumed).
    assert count(pg, "turns", "conversation_id = :c AND status = 'PROCESSING' AND claim_token IS NOT NULL", c=cid) == 1
    assert count(pg, "messages", "conversation_id = :c AND role = 'USER'", c=cid) == 1
    assert count(pg, "messages", "conversation_id = :c AND role = 'ASSISTANT'", c=cid) == 0

    # 2. The next process fails the orphaned turn before it takes a request.
    with served("postgres", pg) as client:
        assert turn_row(pg, cid, turn) == ("FAILED", None), "recovery must precede the first request"
        assert count(pg, "messages", "conversation_id = :c AND role = 'USER'", c=cid) == 1
        assert count(pg, "messages", "conversation_id = :c AND role = 'ASSISTANT'", c=cid) == 0
        ready(client)

        # The contract is unchanged: another question under a used turn_id is a conflict,
        # and it must not disturb the recovered turn.
        other = chat(client, cid, "a different question", turn_id=turn)
        assert_error_code(other, 409, "TURN_ID_CONFLICT")
        assert turn_row(pg, cid, turn) == ("FAILED", None)

        # 3. The same turn_id with its own question is answered — once, with no second USER message.
        retry = chat(client, cid, "dormitory curfew", turn_id=turn)
        assert retry.status_code == 200, retry.text
        assert [m["role"] for m in messages_of(client, cid)] == ["USER", "ASSISTANT"]
        assert turn_row(pg, cid, turn) == ("COMPLETED", None)

        # And a replay returns the stored answer without running anything again.
        replay = chat(client, cid, "dormitory curfew", turn_id=turn)
        assert replay.status_code == 200 and replay.json() == retry.json()
        assert count(pg, "messages", "conversation_id = :c", c=cid) == 2

    # 4. Restarting again recovers nothing, and what was stored survived the restart.
    with served("postgres", pg) as client:
        assert [m["role"] for m in messages_of(client, cid)] == ["USER", "ASSISTANT"]
        assert turn_row(pg, cid, turn) == ("COMPLETED", None)
        # Blast radius is one turn, never the conversation: it can still be deleted.
        assert client.delete(f"/api/v1/conversations/{cid}", headers=headers()).status_code == 204
    assert count(pg, "turns", "conversation_id = :c", c=cid) == 0


@requires_postgres
def test_the_in_process_store_has_no_such_gap_because_a_restart_forgets_everything(
    pdftotext, providers
) -> None:
    """The contrast that made the gap new: before PostgreSQL, a crash erased the claim."""
    with served("memory", None) as before:
        ready(before)
        cid = before.post("/api/v1/conversations", headers=headers()).json()["conversation_id"]
        assert chat(before, cid, turn_id="turn-1").status_code == 200
    with served("memory", None) as after_restart:
        assert after_restart.get(f"/api/v1/conversations/{cid}", headers=headers()).status_code == 404


def test_production_postgres_is_admitted_only_with_a_local_direct_url_and_other_names_stay_refused() -> None:
    # Recovery is decided and implemented; operating activation is ADR-016 A-6, a separate approval.
    # Since M11-5-10 the code admits production under conditions (ADR-016 §12); a remote database
    # and an environment outside the allow-list are still refused at settings load.
    from dask.composition_root import Settings

    common = {
        "admin_bearer_secret": "A" * 43,
        "cors_allow_origins": ("https://example.org",),
        "conversation_store": "postgres",
    }
    with pytest.raises(ValueError, match="directly on this host"):
        Settings(environment="production", database_url="postgresql+psycopg://u@h/db", **common)
    with pytest.raises(ValueError, match="allow-listed environment"):
        Settings(environment="staging", database_url="postgresql+psycopg://u@127.0.0.1/db", **common)


# ------------------------------------------- the same stranding, without a process death


class _CutsTheDatabaseDuringGeneration(ScriptedLLM):
    """Generation is the moment the claim is committed and `complete_turn` is still ahead."""

    def __init__(self, proxy) -> None:
        super().__init__()
        self.proxy = proxy
        self.cut = False

    def generate(self, prompt: str) -> str:
        result = super().generate(prompt)
        if not self.cut:
            self.cut = True
            self.proxy.stop()  # the database vanishes before the completion transaction
        return result


@requires_postgres
def test_a_database_fault_in_a_live_process_still_strands_the_turn_until_it_is_restarted(
    pdftotext, providers, pg
) -> None:
    """The limit ADR-017 §10 keeps: nothing heals a process that lives through the fault.

    `ChatUseCase._release` is best effort. When the completion *and* the release both
    fail against the same unreachable database, the committed claim stays, and the
    running process does not look at it again. What the decision adds is how it ends: a
    restart (below), or the operator tool for a single turn (`test_admin_recover_turn.py`).
    """
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        providers["llm"] = _CutsTheDatabaseDuringGeneration(proxy)
        settings = make_settings(
            "postgres", pg, database_url=url_with_password(pg, port=proxy.port),
            database_pool_size=3, database_connect_timeout_seconds=2,
        )
        with running(settings) as client:
            ready(client)
            cid = start_conversation(client)
            turn = new_turn_id()
            assert_error_code(chat(client, cid, "dormitory curfew", turn_id=turn), 500, "INTERNAL_ERROR")

            proxy.start()  # the database is back; this process never stopped
            assert client.get("/health").status_code == 200
            assert count(pg, "turns", "status = 'PROCESSING'") == 1
            # Still stranded in the live process — and it still holds its instance lock.
            assert_error_code(chat(client, cid, "dormitory curfew", turn_id=turn), 409, "TURN_IN_PROGRESS")
            assert chat(client, cid, "dormitory curfew", turn_id=new_turn_id()).status_code == 200
    finally:
        proxy.stop()

    # The restart is the recovery: the same turn_id is now answered.
    with served("postgres", pg) as restarted:
        assert turn_row(pg, cid, turn) == ("FAILED", None)
        ready(restarted)
        retry = chat(restarted, cid, "dormitory curfew", turn_id=turn)
        assert retry.status_code == 200, retry.text
        assert turn_row(pg, cid, turn) == ("COMPLETED", None)


# --------------------------------------------- real processes, the lock and uvicorn


@requires_postgres
def test_a_second_instance_is_refused_while_the_first_lives_and_starts_after_it_is_killed(
    pdftotext, providers, pg, servers
) -> None:
    first = servers(pg)
    first.wait_serving()
    # A turn claimed while the first instance runs — it is the first instance's, not an orphan.
    strand(pg, "c-live", "t-live", "tok-live")

    second = servers(pg)
    code = second.wait_exit()
    assert code != 0, "a refused instance must not look like a clean exit to the supervisor"
    assert second.health() is None, "a refused instance must never have been listening"
    assert "another process holds the conversation-store instance lock" in second.stderr()
    assert CHILD_PASSWORD not in second.stderr()
    assert turn_row(pg, "c-live", "t-live") == ("PROCESSING", "tok-live"), "a refused start must change nothing"
    assert first.health() == 200

    # The lock owner dies without any cleanup; the server notices the closed socket.
    first.process.send_signal(signal.SIGKILL)
    first.wait_exit()
    third = servers(pg)
    third.wait_serving()
    assert turn_row(pg, "c-live", "t-live") == ("FAILED", None), "the dead owner's turn is an orphan now"


@requires_postgres
def test_sigterm_shuts_the_server_down_and_releases_the_lock(pdftotext, providers, pg, servers) -> None:
    from tests_app.test_postgres_instance_lock import instance_lock_holder_pid

    server = servers(pg)
    server.wait_serving()
    assert instance_lock_holder_pid(pg) is not None
    server.process.send_signal(signal.SIGTERM)
    code = server.wait_exit()
    # Graceful, and — to systemd — a clean stop: `Restart=on-failure` does not restart it.
    # That is exactly why a *lost lock* does not take this path (it exits non-zero itself).
    assert code in (0, -signal.SIGTERM), (code, server.stderr())
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None)


@requires_postgres
def test_a_lost_lock_ends_a_listening_server_with_the_restartable_exit_status(
    pdftotext, providers, pg, servers
) -> None:
    from dask.composition_root import wiring

    server = servers(pg, fast=True)
    server.wait_serving()
    strand(pg, "c-live", "t-live", "tok-live")

    terminate_lock_backend(pg)  # the server ends the lock session: failover, restart, admin action
    code = server.wait_exit(timeout=30)
    assert code == wiring.LOCK_LOST_EXIT_CODE == 75, (code, server.stderr())
    log = server.stderr()
    assert "instance lock lost" in log
    assert CHILD_PASSWORD not in log and "127.0.0.1:" not in log.split("instance lock lost")[1][:400]
    # The dying process did not "clean up" anything on its way out.
    assert turn_row(pg, "c-live", "t-live") == ("PROCESSING", "tok-live")
