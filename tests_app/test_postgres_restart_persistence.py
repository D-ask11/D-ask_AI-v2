"""Restart persistence of the PostgreSQL Conversation store, end to end — M8-7-1.

What this adds to the suite, and what it deliberately does not repeat:

    test_postgres_api_integration::test_data_survives_recreating_the_application
        restart-equivalent *inside one test process* (a second `TestClient`);
    test_postgres_crash_recovery.py
        a process killed **during** a request (a stranded PROCESSING turn), lock and
        exit-status behaviour of real servers.

Here every "restart" is a real **uvicorn server process**, driven only over real HTTP,
stopped by a real signal, and followed by a new process on the same database. The things
only that setup can show:

    A  normal stop (SIGTERM): conversation, messages, turn and citation snapshots come
       back identical; the same `turn_id` replays the stored answer and **the AI is not
       called again** — counted across processes by the provider itself, not inferred.
    B  SIGKILL *after* completion: nothing completed is lost or disturbed, and start-up
       recovery has nothing to do with it (the rows are byte-identical afterwards).
    C  the same journey on the in-process store: the restart erases the conversation, so
       the same `turn_id` is a 404 — the contrast that makes A and B mean something.

Citation snapshots are stored with the answer, independently of the document registry
(which is in-process and starts empty after a restart); the tests show that on purpose.

Needs `DASK_TEST_DATABASE_URL` (disposable `*_test` database). Child processes connect to
that database only. Nothing here touches the operating or Docker PostgreSQL services.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import httpx
import pytest

from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import CURFEW, headers, pdftotext  # noqa: F401
from tests_app.test_postgres_api_integration import (
    admin,  # noqa: F401 - module fixtures shared with the integration tests
    connections_of_service,
    pg,  # noqa: F401
    url_with_password,
)
from tests_app.test_postgres_crash_recovery import CHILD_PASSWORD, free_port
from tests_app.test_postgres_instance_lock import instance_lock_holder_pid, wait_for
from tests_app.turns import new_turn_id

ROOT = Path(__file__).resolve().parents[1]
CONVERSATIONS = "/api/v1/conversations"
QUESTION = "dormitory curfew"

# A real uvicorn process serving the real application. Its only fakes are the two external
# boundaries the rest of the suite fakes the same way: the embedding model (a hash encoder)
# and the LLM — which here also appends one line to a file per call, so the number of AI
# executions is observable from *outside* the process and survives its death.
SERVER = textwrap.dedent(
    """
    import sys
    store, url, root, src, port, counter = sys.argv[1:7]
    sys.path[:0] = [root, src]
    import uvicorn
    from dask.api import app as app_module
    from dask.api.app import create_openai_app
    from dask.composition_root import wiring
    from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
    from tests_app.test_m2_e2e import e2e_settings

    class CountingLLM(ScriptedLLM):
        def generate(self, prompt):
            with open(counter, "a") as handle:
                handle.write("call\\n")
            return super().generate(prompt)

    wiring.build_embedding = lambda settings: HashEmbedding()
    app_module.build_openai_llm = lambda settings: CountingLLM()
    settings = (
        e2e_settings()
        if store == "memory"
        else e2e_settings(conversation_store="postgres", database_url=url)
    )
    uvicorn.run(lambda: create_openai_app(settings), factory=True, host="127.0.0.1",
                port=int(port), log_level="warning")
    """
)


class Instance:
    """One server process and an HTTP client for it. Always stopped, whatever the test does."""

    def __init__(self, store: str, pg_engine, counter: Path) -> None:
        self.store = store
        self.counter = counter
        self.port = free_port()
        url = "-" if store == "memory" else url_with_password(pg_engine, CHILD_PASSWORD)
        self.process = subprocess.Popen(
            [sys.executable, "-I", "-c", SERVER, store, url, str(ROOT), str(ROOT / "src"),
             str(self.port), str(counter)],
            cwd=ROOT,
            env={"PATH": "/usr/bin:/bin"},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.http = httpx.Client(
            base_url=f"http://127.0.0.1:{self.port}", timeout=30, headers=TEST_ADMIN_HEADER
        )
        self._wait_serving()

    @property
    def ai_calls(self) -> int:
        return len(self.counter.read_text().splitlines()) if self.counter.exists() else 0

    def _wait_serving(self, timeout: float = 90) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(f"the server exited ({self.process.returncode}): {self.process.stderr.read()}")
            try:
                if self.http.get("/health").status_code == 200:
                    return
            except httpx.TransportError:
                pass
            time.sleep(0.1)
        raise AssertionError("the server never became healthy")

    def stop(self, sig: int) -> int:
        """Send `sig`, wait for the process to be gone, return its exit status."""
        self.process.send_signal(sig)
        try:
            return self.process.wait(timeout=60)
        finally:
            self.close()

    def close(self) -> None:
        self.http.close()
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=30)
        for stream in (self.process.stdout, self.process.stderr):
            if stream is not None:
                stream.close()

    # -- the product surface, over HTTP only
    def register_document(self) -> str:
        response = self.http.post(
            "/api/v1/documents",
            data={"title": CURFEW["title"]},
            files={"file": (CURFEW["source_name"], CURFEW["content"], "application/pdf")},
        )
        assert response.status_code == 201, response.text
        return response.json()["document_id"]

    def new_conversation(self) -> str:
        response = self.http.post(CONVERSATIONS, headers=headers())
        assert response.status_code == 201, response.text
        return response.json()["conversation_id"]

    def chat(self, conversation_id: str, turn_id: str, query: str = QUESTION) -> httpx.Response:
        return self.http.post(
            "/api/v1/chat",
            headers=headers(),
            json={"conversation_id": conversation_id, "turn_id": turn_id, "query": query},
        )

    def read(self, conversation_id: str) -> dict:
        """Everything the API shows of one conversation."""
        messages = self.http.get(f"{CONVERSATIONS}/{conversation_id}/messages", headers=headers())
        detail = self.http.get(f"{CONVERSATIONS}/{conversation_id}", headers=headers())
        listing = self.http.get(CONVERSATIONS, headers=headers())
        return {
            "messages": (messages.status_code, messages.json()),
            "detail": (detail.status_code, detail.json()),
            "listing": (listing.status_code, listing.json()),
        }


@pytest.fixture
def instances(tmp_path):
    started: list[Instance] = []

    def start(store: str, pg_engine, counter: Path | None = None) -> Instance:
        instance = Instance(store, pg_engine, counter or tmp_path / "ai-calls.txt")
        started.append(instance)
        return instance

    yield start
    for instance in started:
        instance.close()


def complete_one_turn(instance: Instance) -> dict:
    """A document, a conversation and one answered question — through the first process."""
    document_id = instance.register_document()
    cid = instance.new_conversation()
    turn = new_turn_id()
    answered = instance.chat(cid, turn)
    assert answered.status_code == 200, answered.text
    body = answered.json()
    assert body["result_type"] == "GROUNDED_ANSWER" and body["citations"]
    assert instance.ai_calls >= 1
    return {"cid": cid, "turn": turn, "answer": body, "seen": instance.read(cid), "document_id": document_id}


def dump(engine, cid: str) -> dict[str, list[tuple]]:
    """Every stored row of one conversation, in a stable order (claim tokens included)."""
    from sqlalchemy import text

    queries = {
        "conversations": "SELECT * FROM conversations WHERE conversation_id = :c ORDER BY 1",
        "messages": "SELECT * FROM messages WHERE conversation_id = :c ORDER BY sequence",
        "turns": "SELECT * FROM turns WHERE conversation_id = :c ORDER BY turn_id",
        "citation_snapshots": (
            "SELECT s.* FROM citation_snapshots s JOIN messages m ON m.message_id = s.message_id"
            " WHERE m.conversation_id = :c ORDER BY s.message_id, s.position"
        ),
    }
    with engine.connect() as connection:
        return {
            name: [tuple(row) for row in connection.execute(text(sql), {"c": cid})]
            for name, sql in queries.items()
        }


# ------------------------------------------------------------ A: a normal stop


@requires_postgres
def test_a_conversation_survives_a_normal_server_restart_and_its_turn_is_replayed_without_the_ai(
    pdftotext, pg, instances
) -> None:
    first = instances("postgres", pg)
    done = complete_one_turn(first)
    cid, turn, answer = done["cid"], done["turn"], done["answer"]
    calls_before_restart = first.ai_calls

    # What the database holds after the answer: one exchange, a COMPLETED turn without a
    # claim, and one snapshot per citation, in the order the user was shown.
    stored = dump(pg, cid)
    assert [row[3] for row in stored["messages"]] == ["USER", "ASSISTANT"]
    assert [(row[2], row[3], row[4]) for row in stored["turns"]] == [(stored["messages"][0][0], "COMPLETED", None)]
    assert len(stored["citation_snapshots"]) == len(answer["citations"]) >= 1

    # Normal stop. The process ends, its connections and its lock go with it.
    status = first.stop(signal.SIGTERM)
    assert status in (0, -signal.SIGTERM), status
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None)
    assert connections_of_service(pg) == 0
    assert dump(pg, cid) == stored, "stopping the server must not rewrite anything"

    # A new process, the same database, no state of its own.
    second = instances("postgres", pg)
    assert second.ai_calls == calls_before_restart
    # The document registry is in-process and starts empty — yet the citations are still
    # there, because a snapshot is stored with the answer, not looked up in the registry.
    assert second.http.get(f"/api/v1/documents/{done['document_id']}").status_code == 404
    assert second.read(cid) == done["seen"], "the API shows exactly what it showed before the restart"
    assert done["seen"]["messages"][1]["messages"][1]["citations"], "the history carries the snapshots"

    # NFR-R03 across the restart: same turn_id, same query -> the stored answer, no AI.
    replay = second.chat(cid, turn)
    assert replay.status_code == 200 and replay.json() == answer
    assert second.ai_calls == calls_before_restart, "a replay must not execute the AI"
    # ... and nothing was written for it.
    assert dump(pg, cid) == stored

    # Another question under the used turn_id is still a conflict, and still costs nothing.
    conflict = second.chat(cid, turn, "a different question")
    assert conflict.status_code == 409 and conflict.json()["error"]["code"] == "TURN_ID_CONFLICT"
    assert second.ai_calls == calls_before_restart

    # The conversation is alive, not just readable: new work continues where it stopped.
    second.register_document()  # the registry is empty in this process
    follow = second.chat(cid, new_turn_id(), QUESTION)
    assert follow.status_code == 200, follow.text
    assert second.ai_calls > calls_before_restart
    messages = second.read(cid)["messages"][1]["messages"]
    assert [m["role"] for m in messages] == ["USER", "ASSISTANT", "USER", "ASSISTANT"]
    assert messages[:2] == done["seen"]["messages"][1]["messages"], "the first exchange is unchanged"


# ------------------------------------------------ B: killed after the answer was stored


@requires_postgres
def test_a_server_killed_after_completing_a_turn_loses_nothing_and_recovery_leaves_it_alone(
    pdftotext, pg, instances
) -> None:
    first = instances("postgres", pg)
    done = complete_one_turn(first)
    cid, turn, answer = done["cid"], done["turn"], done["answer"]
    calls = first.ai_calls
    stored = dump(pg, cid)

    assert first.stop(signal.SIGKILL) == -signal.SIGKILL  # no shutdown code ran at all

    # The server notices the dead connection by itself and frees the instance lock.
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None), "the killed server kept the lock"
    assert dump(pg, cid) == stored, "a kill after completion must leave the stored rows exactly as they were"

    second = instances("postgres", pg)  # start-up recovery runs here, and has nothing to recover
    assert dump(pg, cid) == stored, "start-up recovery touched a completed conversation"
    assert second.read(cid) == done["seen"]
    replay = second.chat(cid, turn)
    assert replay.status_code == 200 and replay.json() == answer
    assert second.ai_calls == calls, "a replay after a crash must not execute the AI"
    assert dump(pg, cid) == stored

    # Killed again, restarted again: still the same, so recovery is not eating anything over time.
    assert second.stop(signal.SIGKILL) == -signal.SIGKILL
    assert wait_for(lambda: instance_lock_holder_pid(pg) is None)
    third = instances("postgres", pg)
    assert third.read(cid) == done["seen"] and dump(pg, cid) == stored


# ------------------------------------------------- C: the in-process store, for contrast


@requires_postgres
@pytest.mark.parametrize("store", ["memory", "postgres"])
def test_what_a_restart_does_to_a_conversation_depends_on_the_store(
    pdftotext, pg, instances, store
) -> None:
    first = instances(store, pg)
    done = complete_one_turn(first)
    cid, turn = done["cid"], done["turn"]
    assert first.stop(signal.SIGTERM) in (0, -signal.SIGTERM)

    second = instances(store, pg)
    detail = second.http.get(f"{CONVERSATIONS}/{cid}", headers=headers())
    listing = second.http.get(CONVERSATIONS, headers=headers()).json()
    replay = second.chat(cid, turn)

    if store == "memory":
        # The in-process store dies with the process: the conversation, its history and
        # its idempotency record are gone, and the same turn_id has nothing to replay.
        assert detail.status_code == 404
        assert listing["conversations"] == []
        assert replay.status_code == 404 and replay.json()["error"]["code"] == "CONVERSATION_NOT_FOUND"
        assert second.ai_calls == first.ai_calls, "a missing conversation must not run the AI either"
    else:
        assert detail.status_code == 200 and detail.json() == done["seen"]["detail"][1]
        assert [c["conversation_id"] for c in listing["conversations"]] == [cid]
        assert replay.status_code == 200 and replay.json() == done["answer"]
        assert second.ai_calls == first.ai_calls, "the replay must not run the AI"
