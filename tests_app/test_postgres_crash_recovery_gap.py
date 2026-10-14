"""Reproduction of the open Crash Recovery gap — ADR-016 A-4, ADR-017 (Proposed).

This file **characterises today's behaviour; it does not endorse it and it fixes
nothing.** No TTL, lease, claim takeover or automatic reassignment exists, because
none is approved (persistence-design §7, ADR-016 §5). When a recovery behaviour is
decided, the assertions marked `KNOWN GAP` are the ones that change — replace them
with the decided behaviour, do not delete the reproduction.

What is reproduced, with a real process kill rather than a simulated state:

    a server process claims a turn (PROCESSING + claim_token committed), starts the
    AI call, and is SIGKILLed. A new process starts on the same database.

With the in-process store the restart wiped the turn. With PostgreSQL it does not,
so the turn stays PROCESSING and every retry of that `turn_id` answers
`TURN_IN_PROGRESS` (409) for as long as the row exists — System-Architecture §33's
sentence "no permanent PROCESSING turn remains" is true only when the release
(`fail_turn`) itself succeeds. A killed process is one way it does not; the second
test class below shows the other: the process lives, the database is unreachable
for the completion and the release, and the turn is stranded all the same.

The activation block (`Settings`, tested in `test_conversation_store_config.py`) is
the control that keeps this from reaching users until a decision is made.

Needs `DASK_TEST_DATABASE_URL`; the child process connects to the same disposable
test database and never to anything else.
"""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from tests_app import pg_support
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
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]

# The child builds the real application over the test database. Its only fake is
# the LLM: on the first generation call it kills its own process, which is as close
# to "the server crashed mid-request" as a test can get without a debugger.
CHILD = textwrap.dedent(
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


def crash_a_server_mid_request(admin_engine) -> dict:
    child = subprocess.Popen(
        [
            sys.executable, "-I", "-c", CHILD,
            url_with_password(admin_engine, "child-pw"), str(ROOT), str(ROOT / "src"),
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


@requires_postgres
def test_a_killed_server_leaves_its_turn_processing_and_retries_stay_in_progress(
    pdftotext, providers, pg
) -> None:
    ids = crash_a_server_mid_request(pg)
    cid, turn = ids["conversation_id"], ids["turn_id"]

    # 1. What the dead process left behind (verified in the database, not assumed).
    assert count(pg, "turns", "conversation_id = :c AND status = 'PROCESSING' AND claim_token IS NOT NULL", c=cid) == 1
    assert count(pg, "messages", "conversation_id = :c AND role = 'USER'", c=cid) == 1
    assert count(pg, "messages", "conversation_id = :c AND role = 'ASSISTANT'", c=cid) == 0
    from sqlalchemy import text

    with pg.connect() as connection:  # the row lock died with the connection
        locked = connection.execute(
            text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE NOWAIT"), {"c": cid}
        ).first()
    assert locked is not None

    # 2. A new process, same database: the stuck turn is visible and unanswered.
    with served("postgres", pg) as client:
        ready(client)
        assert [m["role"] for m in messages_of(client, cid)] == ["USER"]

        # KNOWN GAP (ADR-017): the same turn_id is refused, now and on every later retry.
        for _ in range(3):
            stuck = chat(client, cid, "dormitory curfew", turn_id=turn)
            assert_error_code(stuck, 409, "TURN_IN_PROGRESS")
            time.sleep(0.05)
        assert count(pg, "turns", "conversation_id = :c AND status = 'PROCESSING'", c=cid) == 1

        # KNOWN GAP (ADR-017): a retry with a *different* query is a TURN_ID_CONFLICT, not a recovery.
        other = chat(client, cid, "a different question", turn_id=turn)
        assert other.status_code == 409

        # Blast radius: one turn, not the conversation. A new turn_id works, the unanswered
        # question never becomes context (§42.2), and the conversation can still be deleted.
        fresh = chat(client, cid, "dormitory curfew")
        assert fresh.status_code == 200, fresh.text
        roles = [m["role"] for m in messages_of(client, cid)]
        assert roles == ["USER", "USER", "ASSISTANT"]
        assert client.delete(f"/api/v1/conversations/{cid}", headers=headers()).status_code == 204
    assert count(pg, "turns", "conversation_id = :c", c=cid) == 0


@requires_postgres
def test_the_in_process_store_has_no_such_gap_because_a_restart_forgets_everything(
    pdftotext, providers
) -> None:
    """The contrast that makes the gap new: before PostgreSQL, a crash erased the claim."""
    with served("memory", None) as before:
        ready(before)
        cid = before.post("/api/v1/conversations", headers=headers()).json()["conversation_id"]
        assert chat(before, cid, turn_id="turn-1").status_code == 200
    with served("memory", None) as after_restart:
        # The whole conversation, and with it any stuck claim, is gone.
        assert after_restart.get(f"/api/v1/conversations/{cid}", headers=headers()).status_code == 404


def test_the_activation_block_is_what_keeps_this_gap_away_from_production() -> None:
    from dask.composition_root import Settings

    with pytest.raises(ValueError, match="crash recovery is undecided"):
        Settings(
            environment="production",
            admin_bearer_secret="A" * 43,
            cors_allow_origins=("https://example.org",),
            conversation_store="postgres",
            database_url="postgresql+psycopg://u@h/db",
        )


# ------------------------------------------- the same gap, without a process death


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
def test_a_database_fault_between_claim_and_completion_strands_the_turn_in_a_live_process(
    pdftotext, providers, pg
) -> None:
    """KNOWN GAP (ADR-017): the process survives, yet the turn stays PROCESSING.

    `ChatUseCase._release` is best effort and assumes that a store which cannot
    complete a turn also forgets it. That holds for the in-process store (its
    lifetime is the process's). PostgreSQL keeps the committed claim: the completion
    fails, the release (`fail_turn`) fails against the same unreachable database, and
    when the database returns the turn is still PROCESSING. So the stuck turn needs
    no crash — a network blip, a pool or lock timeout during `complete_turn` is
    enough. Same outcome as a SIGKILL, same open decision, wider set of triggers.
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
            assert count(pg, "turns", "status = 'PROCESSING'") == 1  # KNOWN GAP
            retry = chat(client, cid, "dormitory curfew", turn_id=turn)
            assert_error_code(retry, 409, "TURN_IN_PROGRESS")  # KNOWN GAP
            # A new turn id is unaffected, exactly as after a crash.
            assert chat(client, cid, "dormitory curfew", turn_id=new_turn_id()).status_code == 200
    finally:
        proxy.stop()
