"""The Conversation API over HTTP, on the in-process and the PostgreSQL store — M8-5.

Every test builds the application the way a deployment does — `create_openai_app`
over `Settings`, so the store is chosen by `Settings.conversation_store`, the
engine is created and migration-checked by the Composition Root, and the lifespan
disposes it. Only the two external boundaries are replaced, at their production
factories, exactly as `test_m2_e2e.py` does: the embedding model and the LLM
provider. The parser, index, retrieval, sufficiency, generation, citation
projection, message persistence, router, error handlers and middleware are
production code. Nothing here calls a service or use-case method.

Database safety. PostgreSQL tests need `DASK_TEST_DATABASE_URL`, and skip without
it (the memory half still runs). The target is identified before anything is
dropped (`pg_support.assert_disposable_target`): loopback host, not 5432/5433, a
`_test` database, the server reports the same database and port, and the cluster
has no database called `dask`. The operating database and the Docker service are
never contacted. The outage tests go through a local TCP proxy in front of the
test cluster, so "the database died" is simulated without stopping a server.

`X-Owner-Id` is a caller-provided logical owner, not authentication (FR-C02, NFR-S02
Phase 1). The owner tests below check logical isolation only and claim nothing
about security.
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import re
import socket
import threading
import time
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from dask.api import app as app_module
from dask.api.app import create_app, create_openai_app
from dask.composition_root import wiring
from dask.errors import SystemFailure
from dask.log import JsonFormatter
from tests_app import pg_support
from tests_app.conftest import TEST_ADMIN_HEADER
from tests_app.pg_support import requires_postgres
from tests_app.test_api_v1 import ScriptedLLM
from tests_app.test_conversation_concurrency import WAIT, Gate, Worker
from tests_app.test_m2_e2e import (  # noqa: F401 - pytest fixtures and shared helpers
    CURFEW,
    OTHER_OWNER,
    OWNER,
    assert_error,
    e2e_settings,
    headers,
    pdftotext,
    providers,
    register,
    start_conversation,
)
from tests_app.turns import new_turn_id

UTC_TIMESTAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?Z")
CONVERSATIONS = "/api/v1/conversations"
CHAT = "/api/v1/chat"
QUESTION = "dormitory curfew"
PASSWORD = "pw-SECRET-4711"
SENTINEL_QUESTION = "dormitory curfew SENTINEL-QUESTION-8c1f"
SENTINEL_OWNER = "owner-SENTINEL-3b9d"
OTHER = OTHER_OWNER


# ------------------------------------------------------------------ plumbing


@pytest.fixture(scope="module")
def admin():
    """An engine on the disposable test database, reset to Alembic head."""
    if not pg_support.URL:
        pytest.skip("DASK_TEST_DATABASE_URL is not set")
    yield from pg_support.migrated_engine()


@pytest.fixture
def pg(admin):
    """The disposable database at head and empty, for one test."""
    pg_support.ensure_head(admin)
    pg_support.truncate(admin)
    return admin


def url_with_password(admin, password: str = PASSWORD, *, port: int | None = None) -> str:
    """The test URL carrying a password. The cluster uses trust auth, so it is accepted."""
    url = admin.url.set(password=password)
    if port is not None:
        url = url.set(port=port)
    return url.render_as_string(hide_password=False)


def make_settings(store: str, admin=None, **overrides):
    extra = {"conversation_store": store}
    if store == "postgres":
        extra["database_url"] = overrides.pop("database_url", None) or url_with_password(admin)
    return e2e_settings(**extra, **overrides)


@contextlib.contextmanager
def running(settings) -> Iterator[TestClient]:
    """The deployed application, started and shut down through its lifespan.

    `with TestClient` runs the lifespan, so leaving the block is what disposes
    the PostgreSQL engine — the same code path uvicorn's shutdown takes.
    """
    app = create_openai_app(settings)
    with TestClient(app, raise_server_exceptions=False) as client:
        client.headers.update(TEST_ADMIN_HEADER)
        yield client


@pytest.fixture(params=["memory", "postgres"])
def store(request, admin_or_none):
    if request.param == "postgres" and admin_or_none is None:
        pytest.skip("DASK_TEST_DATABASE_URL is not set")
    return request.param


@pytest.fixture
def admin_or_none(request):
    """The prepared database when PostgreSQL tests are enabled, else `None`."""
    if not pg_support.URL:
        return None
    return request.getfixturevalue("pg")


def served(store: str, admin_or_none, **overrides) -> contextlib.AbstractContextManager:
    return running(make_settings(store, admin_or_none, **overrides))


def ready(client: TestClient) -> TestClient:
    assert register(client, CURFEW).status_code == 201
    return client


def chat(client: TestClient, conversation_id: str, query: str = QUESTION, *, turn_id=None, owner=OWNER):
    return client.post(
        CHAT,
        headers=headers(owner),
        json={
            "conversation_id": conversation_id,
            "turn_id": turn_id or new_turn_id(),
            "query": query,
        },
    )


def messages_of(client: TestClient, conversation_id: str, owner: str = OWNER) -> list[dict]:
    response = client.get(f"{CONVERSATIONS}/{conversation_id}/messages", headers=headers(owner))
    assert response.status_code == 200, response.text
    return response.json()["messages"]


class SlowLLM(ScriptedLLM):
    """A provider that takes long enough for concurrent requests to overlap."""

    def __init__(self, delay: float = 0.4) -> None:
        super().__init__()
        self.delay = delay
        self.generations = 0
        self._count = threading.Lock()

    def generate(self, prompt: str) -> str:
        result = super().generate(prompt)
        if "contextualized_query" not in result:
            with self._count:
                self.generations += 1
            time.sleep(self.delay)
        return result


class TcpProxy:
    """A loopback TCP forwarder that can be cut and restored on the same port.

    `stop()` closes the listener and every live connection, which is what the
    application sees when its database disappears; `start()` brings the same port
    back. `blackhole()` accepts connections and never answers, the other way a
    database fails: a hang rather than a refusal.
    """

    def __init__(self, target_host: str, target_port: int) -> None:
        self.target = (target_host, target_port)
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        self.port = probe.getsockname()[1]
        probe.close()
        self._listener: socket.socket | None = None
        self._sockets: list[socket.socket] = []
        self._lock = threading.Lock()
        self._mode = "forward"

    def start(self, mode: str = "forward") -> None:
        self._mode = mode
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", self.port))
        listener.listen(64)
        self._listener = listener
        threading.Thread(target=self._accept, args=(listener,), daemon=True).start()

    def blackhole(self) -> None:
        self.stop()
        self.start("blackhole")

    def stop(self) -> None:
        listener, self._listener = self._listener, None
        if listener is not None:
            # On Linux, close() alone leaves a listener that another thread is blocked
            # in accept() on alive in the kernel — it would keep taking connections.
            # shutdown() wakes the accept loop first.
            with contextlib.suppress(OSError):
                listener.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                listener.close()
        with self._lock:
            sockets, self._sockets = self._sockets, []
        for sock in sockets:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()

    def _accept(self, listener: socket.socket) -> None:
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            with self._lock:
                self._sockets.append(client)
            if self._mode == "blackhole":
                continue
            try:
                upstream = socket.create_connection(self.target)
            except OSError:
                client.close()
                continue
            with self._lock:
                self._sockets.append(upstream)
            threading.Thread(target=self._pump, args=(client, upstream), daemon=True).start()
            threading.Thread(target=self._pump, args=(upstream, client), daemon=True).start()

    @staticmethod
    def _pump(source: socket.socket, sink: socket.socket) -> None:
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        finally:
            for sock in (source, sink):
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)


class LogCapture:
    """Everything the process logs, formatted the two ways the deployment can.

    `configure_logging` replaces the root handlers each time an application is
    created, which would drop a `caplog` handler, so tests patch it out and attach
    this directly to the root logger at DEBUG — the most verbose setting.
    """

    def __init__(self) -> None:
        self.records: list[logging.LogRecord] = []
        self.handler = logging.Handler(logging.DEBUG)
        self.handler.emit = self.records.append  # type: ignore[method-assign]
        self._json = JsonFormatter()
        self._text = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")

    def text(self) -> str:
        """Each record as the json format and the text format print it (with traceback)."""
        out = io.StringIO()
        for record in self.records:
            out.write(self._json.format(record) + "\n")
            out.write(self._text.format(record) + "\n")
        return out.getvalue()

    def system_failures(self) -> list[str]:
        return [
            str(record.exc_info[1])
            for record in self.records
            if record.exc_info and isinstance(record.exc_info[1], SystemFailure)
        ]


@pytest.fixture
def logs(monkeypatch):
    capture = LogCapture()
    root = logging.getLogger()
    previous = root.level
    monkeypatch.setattr(app_module, "configure_logging", lambda **_: None)
    root.addHandler(capture.handler)
    root.setLevel(logging.DEBUG)
    try:
        yield capture
    finally:
        root.removeHandler(capture.handler)
        root.setLevel(previous)


def count(admin, table: str, where: str = "TRUE", **params) -> int:
    from sqlalchemy import text

    with admin.connect() as connection:
        return connection.execute(text(f"SELECT count(*) FROM {table} WHERE {where}"), params).scalar_one()


# ============================================ 1. the journey, on both stores


def journey(client: TestClient, llm: ScriptedLLM) -> list[tuple]:
    """One continuous use of the Conversation API; returns (step, status, body) rows.

    Ids, timestamps and request ids are normalised so two runs — on different
    stores, in different processes — compare equal exactly when the observable
    contract is the same.
    """
    seen: dict[str, str] = {}
    timestamps: list[str] = []

    def norm(value, key=None):
        if isinstance(value, dict):
            return {k: norm(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [norm(v) for v in value]
        if key in ("conversation_id", "message_id", "reply_to") and isinstance(value, str):
            return seen.setdefault(value, f"<{key}:{len(seen) + 1}>")
        if key == "created_at":
            timestamps.append(value)
            return "<timestamp>"
        if key == "request_id":
            return "<request-id>"
        return value

    rows: list[tuple] = []

    def record(step: str, response) -> None:
        body = response.json() if response.content else None
        rows.append((step, response.status_code, norm(body)))

    created = client.post(CONVERSATIONS, headers=headers(OWNER))
    record("create", created)
    cid = created.json()["conversation_id"]
    record("list-owner", client.get(CONVERSATIONS, headers=headers(OWNER)))
    record("list-other-owner", client.get(CONVERSATIONS, headers=headers(OTHER)))

    turn = new_turn_id()
    first = chat(client, cid, QUESTION, turn_id=turn)
    record("chat", first)
    calls_after_first = llm.calls
    replay = chat(client, cid, QUESTION, turn_id=turn)
    record("chat-replay-same-turn", replay)
    assert replay.json() == first.json()
    assert llm.calls == calls_after_first, "a replayed turn must not run the AI again"
    record("chat-same-turn-other-query", chat(client, cid, "a different question", turn_id=turn))

    record("get", client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)))
    record("messages", client.get(f"{CONVERSATIONS}/{cid}/messages", headers=headers(OWNER)))
    # Logical owner separation (FR-C02). Not a security claim: X-Owner-Id is not authentication.
    record("get-other-owner", client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OTHER)))
    record("messages-other-owner", client.get(f"{CONVERSATIONS}/{cid}/messages", headers=headers(OTHER)))
    record("chat-other-owner", chat(client, cid, QUESTION, owner=OTHER))
    record("delete-other-owner", client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OTHER)))

    record("chat-follow-up", chat(client, cid, "weekends"))
    record("messages-after-follow-up", client.get(f"{CONVERSATIONS}/{cid}/messages", headers=headers(OWNER)))

    record("delete", client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)))
    record("get-after-delete", client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)))
    record("messages-after-delete", client.get(f"{CONVERSATIONS}/{cid}/messages", headers=headers(OWNER)))
    record("chat-after-delete", chat(client, cid, QUESTION))
    record("delete-again", client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)))
    record("list-after-delete", client.get(CONVERSATIONS, headers=headers(OWNER)))
    record(
        "chat-without-owner",
        client.post(CHAT, json={"conversation_id": cid, "turn_id": "t", "query": QUESTION}),
    )
    # ADR-016 §9.2: PostgreSQL returns the same instant in UTC. What the API *prints* must
    # not depend on the store, so every timestamp seen is checked in its raw form.
    assert timestamps and all(UTC_TIMESTAMP.fullmatch(t) for t in timestamps), timestamps
    return rows


def test_the_whole_conversation_journey_over_http(pdftotext, providers, store, admin_or_none) -> None:
    with served(store, admin_or_none) as client:
        ready(client)
        rows = {step: (status, body) for step, status, body in journey(client, providers["llm"])}

    assert rows["create"][0] == 201
    assert [c["title"] for c in rows["list-owner"][1]["conversations"]] == [None]
    assert rows["list-other-owner"][1] == {"conversations": []}
    status, body = rows["chat"]
    assert status == 200 and body["result_type"] == "GROUNDED_ANSWER" and body["citations"]
    assert rows["chat-replay-same-turn"] == rows["chat"]
    assert rows["chat-same-turn-other-query"][0] == 409
    assert rows["chat-same-turn-other-query"][1]["error"]["code"] == "TURN_ID_CONFLICT"
    assert rows["get"][1]["title"] == QUESTION

    user, assistant = rows["messages"][1]["messages"]
    assert (user["role"], assistant["role"]) == ("USER", "ASSISTANT")
    assert assistant["reply_to"] == user["message_id"]
    assert assistant["result_type"] == "GROUNDED_ANSWER"
    # The citation snapshot stored with the answer is what history returns.
    assert assistant["citations"] == body["citations"]

    for step in ("get-other-owner", "messages-other-owner", "chat-other-owner", "delete-other-owner"):
        assert rows[step][0] == 403 and rows[step][1]["error"]["code"] == "CONVERSATION_FORBIDDEN", step
    assert len(rows["messages-after-follow-up"][1]["messages"]) == 4
    assert rows["delete"][0] == 204
    for step in ("get-after-delete", "messages-after-delete", "chat-after-delete", "delete-again"):
        assert rows[step][0] == 404 and rows[step][1]["error"]["code"] == "CONVERSATION_NOT_FOUND", step
    assert rows["list-after-delete"][1] == {"conversations": []}
    assert rows["chat-without-owner"][0] == 400


@requires_postgres
def test_both_stores_present_the_same_api_contract(pdftotext, monkeypatch, pg) -> None:
    """The same journey, run on each store, produces the same normalised transcript."""
    transcripts = {}
    for backend in ("memory", "postgres"):
        llm = ScriptedLLM()
        monkeypatch.setattr(app_module, "build_openai_llm", lambda settings, _llm=llm: _llm)
        monkeypatch.setattr(wiring, "build_embedding", lambda settings: _embedding())
        pg_support.truncate(pg)
        with served(backend, pg) as client:
            ready(client)
            transcripts[backend] = journey(client, llm)
    assert transcripts["memory"] == transcripts["postgres"]
    assert len(transcripts["memory"]) >= 20


def _embedding():
    from tests_app.test_api_v1 import HashEmbedding

    return HashEmbedding()


# ======================================== 2. what PostgreSQL actually stored


@requires_postgres
def test_an_answer_and_its_citation_snapshots_are_stored_together(pdftotext, providers, pg) -> None:
    with served("postgres", pg) as client:
        ready(client)
        cid = start_conversation(client)
        body = chat(client, cid).json()
        assert body["citations"]

    assert count(pg, "messages", "conversation_id = :c", c=cid) == 2
    assert count(pg, "turns", "conversation_id = :c AND status = 'COMPLETED' AND claim_token IS NULL", c=cid) == 1
    from sqlalchemy import text

    with pg.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT s.position, s.title, s.source_name, s.source_type FROM citation_snapshots s"
                " JOIN messages m ON m.message_id = s.message_id"
                " WHERE m.conversation_id = :c ORDER BY s.position"
            ),
            {"c": cid},
        ).all()
    assert [r.position for r in rows] == list(range(1, len(body["citations"]) + 1))
    assert [(r.title, r.source_name, r.source_type) for r in rows] == [
        (c["title"], c["source_name"], c["source_type"]) for c in body["citations"]
    ]


@requires_postgres
def test_data_survives_recreating_the_application(pdftotext, providers, pg) -> None:
    """Restart-equivalent: a second application on the same database sees everything."""
    llm = providers["llm"]
    turn = new_turn_id()
    with served("postgres", pg) as first:
        ready(first)
        cid = start_conversation(first)
        answered = chat(first, cid, QUESTION, turn_id=turn)
        assert answered.status_code == 200
        history = messages_of(first, cid)
        listing = first.get(CONVERSATIONS, headers=headers(OWNER)).json()
        detail = first.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).json()
    calls = llm.calls

    # The first application and its engine are gone; this one starts from the database alone.
    with served("postgres", pg) as second:
        ready(second)
        assert messages_of(second, cid) == history
        assert second.get(CONVERSATIONS, headers=headers(OWNER)).json() == listing
        assert second.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).json() == detail
        # NFR-R03 across the restart: the stored answer is replayed, the AI does not run.
        replay = chat(second, cid, QUESTION, turn_id=turn)
        assert replay.status_code == 200 and replay.json() == answered.json()
        assert llm.calls == calls
        conflict = chat(second, cid, "something else", turn_id=turn)
        assert_error_code(conflict, 409, "TURN_ID_CONFLICT")
        # New work continues the same conversation: sequences keep counting.
        assert chat(second, cid, "weekends").status_code == 200
        assert len(messages_of(second, cid)) == 4
        assert second.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 204

    with served("postgres", pg) as third:
        assert third.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 404
        assert count(pg, "messages", "conversation_id = :c", c=cid) == 0


def assert_error_code(response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.json()["error"]["code"] == code


# ============================================================ 3. concurrency


def test_concurrent_requests_for_one_turn_run_the_ai_once(
    pdftotext, providers, store, admin_or_none
) -> None:
    llm = providers["llm"] = SlowLLM(0.5)
    with served(store, admin_or_none) as client:
        ready(client)
        cid = start_conversation(client)
        turn = new_turn_id()
        workers = [Worker(f"w{i}", lambda: chat(client, cid, QUESTION, turn_id=turn)).start() for i in range(6)]
        for worker in workers:
            worker.join()
            assert worker.error is None
        statuses = [w.result.status_code for w in workers]
        codes = [w.result.json().get("error", {}).get("code") for w in workers]

        assert llm.generations == 1, "NFR-R03: exactly one request may run the AI for a turn"
        assert set(statuses) <= {200, 409} and 200 in statuses
        assert {c for c in codes if c} <= {"TURN_IN_PROGRESS"}
        bodies = [w.result.json() for w in workers if w.result.status_code == 200]
        assert all(body == bodies[0] for body in bodies)
        stored = messages_of(client, cid)
        assert [m["role"] for m in stored] == ["USER", "ASSISTANT"]


def test_concurrent_distinct_turns_are_all_stored_in_a_consistent_order(
    pdftotext, providers, store, admin_or_none
) -> None:
    providers["llm"] = SlowLLM(0.2)
    with served(store, admin_or_none) as client:
        ready(client)
        cid = start_conversation(client)
        workers = [
            Worker(f"w{i}", lambda i=i: chat(client, cid, f"dormitory curfew {i}")).start()
            for i in range(6)
        ]
        for worker in workers:
            worker.join()
            assert worker.error is None
            assert worker.result.status_code == 200, worker.result.text
        stored = messages_of(client, cid)
        assert len(stored) == 12
        position = {m["message_id"]: index for index, m in enumerate(stored)}
        answers = [m for m in stored if m["role"] == "ASSISTANT"]
        assert len({m["reply_to"] for m in answers}) == 6
        for answer in answers:  # every answer follows the question it replies to
            assert position[answer["reply_to"]] < position[answer["message_id"]]
        assert len({m["message_id"] for m in stored}) == 12


def test_a_delete_during_the_ai_call_wins_and_nothing_is_resurrected(
    pdftotext, providers, store, admin_or_none
) -> None:
    from tests_app.test_api_concurrency import PausingLLM

    llm = providers["llm"] = PausingLLM()
    with served(store, admin_or_none) as client:
        ready(client)
        cid = start_conversation(client)
        worker = Worker("chat", lambda: chat(client, cid)).start()
        try:
            llm.gate.wait_reached()
            deleted = client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER))
            assert deleted.status_code == 204
        finally:
            llm.gate.release.set()
        worker.join()
        assert worker.error is None
        assert_error_code(worker.result, 404, "CONVERSATION_NOT_FOUND")
        assert client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 404
    if store == "postgres":
        for table in ("conversations", "messages", "turns"):
            assert count(admin_or_none, table) == 0, f"{table} kept rows of a deleted conversation"
        assert count(admin_or_none, "citation_snapshots") == 0


# ================================================== 4. rollback on a failure


@requires_postgres
def test_a_failure_inside_the_completion_transaction_rolls_everything_back(
    pdftotext, providers, pg
) -> None:
    """The answer, its citations and the COMPLETED state commit together or not at all."""
    from sqlalchemy import text

    with pg.begin() as connection:
        connection.execute(
            text(
                "CREATE FUNCTION reject_snapshot() RETURNS trigger LANGUAGE plpgsql AS"
                " $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$"
            )
        )
        connection.execute(
            text(
                "CREATE TRIGGER reject_snapshot BEFORE INSERT ON citation_snapshots"
                " FOR EACH ROW EXECUTE FUNCTION reject_snapshot()"
            )
        )
    removed = False
    try:
        with served("postgres", pg) as client:
            ready(client)
            cid = start_conversation(client)
            turn = new_turn_id()
            failed = chat(client, cid, QUESTION, turn_id=turn)
            assert_error_code(failed, 500, "INTERNAL_ERROR")
            assert "injected" not in failed.text and "INSERT" not in failed.text

            # §33: the question was stored before the AI ran and stays; no answer exists.
            assert [m["role"] for m in messages_of(client, cid)] == ["USER"]
            assert count(pg, "messages", "role = 'ASSISTANT'") == 0
            assert count(pg, "citation_snapshots") == 0
            assert count(pg, "turns", "status = 'FAILED' AND claim_token IS NULL") == 1

            with pg.begin() as connection:
                connection.execute(text("DROP TRIGGER reject_snapshot ON citation_snapshots"))
                connection.execute(text("DROP FUNCTION reject_snapshot()"))
            removed = True

            # The same turn_id retries: the stored question is reused, not duplicated.
            retried = chat(client, cid, QUESTION, turn_id=turn)
            assert retried.status_code == 200, retried.text
            assert [m["role"] for m in messages_of(client, cid)] == ["USER", "ASSISTANT"]
            assert count(pg, "turns", "status = 'COMPLETED'") == 1
    finally:
        if not removed:
            with pg.begin() as connection:
                connection.execute(text("DROP TRIGGER IF EXISTS reject_snapshot ON citation_snapshots"))
                connection.execute(text("DROP FUNCTION IF EXISTS reject_snapshot()"))


@requires_postgres
def test_an_ai_failure_leaves_a_retryable_question_not_a_stuck_turn(
    pdftotext, providers, pg
) -> None:
    from tests_app.test_api_v1 import ExplodingLLM

    providers["llm"] = ExplodingLLM()
    with served("postgres", pg) as client:
        ready(client)
        cid = start_conversation(client)
        turn = new_turn_id()
        assert_error_code(chat(client, cid, QUESTION, turn_id=turn), 500, "INTERNAL_ERROR")
        assert count(pg, "turns", "status = 'FAILED'") == 1
        assert count(pg, "turns", "status = 'PROCESSING'") == 0
        providers["llm"].generate = ScriptedLLM().generate  # the provider recovers
        assert chat(client, cid, QUESTION, turn_id=turn).status_code == 200
        assert [m["role"] for m in messages_of(client, cid)] == ["USER", "ASSISTANT"]


# ======================================================= 5. database failures


@requires_postgres
def test_a_database_outage_is_a_clean_500_and_the_service_recovers(
    pdftotext, providers, pg, logs
) -> None:
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        settings = make_settings(
            "postgres", pg, database_url=url_with_password(pg, port=proxy.port),
            database_pool_size=3, database_connect_timeout_seconds=2,
        )
        with running(settings) as client:
            ready(client)
            cid = start_conversation(client)
            assert chat(client, cid, SENTINEL_QUESTION).status_code == 200

            proxy.stop()  # the database vanishes; pooled connections are dead
            started = time.monotonic()
            outage = {
                "get": client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)),
                "list": client.get(CONVERSATIONS, headers=headers(OWNER)),
                "create": client.post(CONVERSATIONS, headers=headers(OWNER)),
                "chat": chat(client, cid, SENTINEL_QUESTION),
                "delete": client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)),
            }
            assert time.monotonic() - started < 15, "an outage must fail fast, not hang"
            for name, response in outage.items():
                assert_error_code(response, 500, "INTERNAL_ERROR")
                assert set(response.json()["error"]) == {"code", "message", "request_id"}, name
                assert SENTINEL_QUESTION not in response.text and PASSWORD not in response.text
            # Liveness does not depend on the database.
            assert client.get("/health").status_code == 200

            proxy.start()  # the database returns; no restart of the application
            assert client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 200
            assert len(messages_of(client, cid)) == 2
    finally:
        proxy.stop()

    failures = logs.system_failures()
    assert failures and all("conversation store error" in f for f in failures)
    assert PASSWORD not in logs.text() and SENTINEL_QUESTION not in logs.text()


@requires_postgres
def test_a_connection_killed_on_the_server_is_replaced_transparently(
    pdftotext, providers, pg
) -> None:
    from sqlalchemy import text

    with served("postgres", pg) as client:
        ready(client)
        cid = start_conversation(client)
        assert chat(client, cid).status_code == 200
        with pg.begin() as connection:
            killed = connection.execute(
                text(
                    "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity"
                    " WHERE application_name = 'dask-conversations'"
                )
            ).scalar_one()
        assert killed >= 1
        # pool_pre_ping notices the dead connection and replaces it.
        assert client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 200
        assert chat(client, cid, "weekends").status_code == 200


@requires_postgres
def test_a_database_that_accepts_but_never_answers_is_bounded_by_the_connect_timeout(
    pdftotext, providers, pg
) -> None:
    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        settings = make_settings(
            "postgres", pg, database_url=url_with_password(pg, port=proxy.port),
            database_pool_size=2, database_connect_timeout_seconds=1,
        )
        with running(settings) as client:
            ready(client)
            proxy.blackhole()  # accepts TCP, answers nothing
            started = time.monotonic()
            response = client.post(CONVERSATIONS, headers=headers(OWNER))
            elapsed = time.monotonic() - started
            assert_error_code(response, 500, "INTERNAL_ERROR")
            assert elapsed < 8, f"the connect timeout (1s) did not bound the wait: {elapsed:.1f}s"
    finally:
        proxy.stop()


@requires_postgres
def test_a_lock_held_by_another_session_is_bounded_and_keeps_the_event_loop_free(
    pdftotext, providers, pg, logs
) -> None:
    from sqlalchemy import text

    # A long lock wait makes the difference visible: were the route to run on the event
    # loop, the probe below would wait out the rest of these 2 s instead of 50 ms.
    settings = make_settings("postgres", pg, database_lock_timeout_ms=2000)
    with running(settings) as client:
        ready(client)
        cid = start_conversation(client)
        with pg.connect() as holder:  # a stuck session holding the conversation's row lock
            holder.execute(
                text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"), {"c": cid}
            )
            blocked = Worker("delete", lambda: client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER))).start()
            time.sleep(0.3)  # the request is now waiting for the row lock
            # While that request waits for the lock, the process still answers.
            probe_started = time.monotonic()
            assert client.get("/health").status_code == 200
            assert time.monotonic() - probe_started < 0.5, "a database wait blocked the event loop"
            blocked.join()
            assert blocked.error is None
            assert_error_code(blocked.result, 500, "INTERNAL_ERROR")

            chat_attempt = chat(client, cid)
            assert_error_code(chat_attempt, 500, "INTERNAL_ERROR")
            holder.rollback()

        # Nothing was half-done while the lock was held, and the conversation is usable.
        assert messages_of(client, cid) == []
        assert chat(client, cid).status_code == 200
    assert any("55P03" in failure for failure in logs.system_failures())


@requires_postgres
def test_a_slow_statement_is_cancelled_by_the_statement_timeout(
    pdftotext, providers, pg, logs
) -> None:
    from sqlalchemy import text

    settings = make_settings("postgres", pg, database_statement_timeout_ms=300, database_lock_timeout_ms=9000)
    with running(settings) as client:
        ready(client)
        cid = start_conversation(client)
        assert chat(client, cid).status_code == 200
        with pg.connect() as holder:
            holder.execute(text("LOCK TABLE messages IN ACCESS EXCLUSIVE MODE"))
            started = time.monotonic()
            response = client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER))
            assert time.monotonic() - started < 3
            assert_error_code(response, 500, "INTERNAL_ERROR")
            holder.rollback()
        assert client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 200
    assert any("57014" in failure for failure in logs.system_failures())


@requires_postgres
def test_pool_exhaustion_fails_after_the_pool_timeout_instead_of_queueing_forever(
    pdftotext, providers, pg
) -> None:
    settings = make_settings(
        "postgres", pg, database_pool_size=1, database_max_overflow=0, database_pool_timeout_seconds=0.4
    )
    with running(settings) as client:
        ready(client)
        cid = start_conversation(client)
        engine = client.app.state.conversations._repository._engine  # the one pooled connection
        held = engine.connect()
        try:
            started = time.monotonic()
            response = client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER))
            elapsed = time.monotonic() - started
            assert_error_code(response, 500, "INTERNAL_ERROR")
            assert 0.3 < elapsed < 3, f"pool_timeout (0.4s) was not honoured: {elapsed:.2f}s"
            assert client.get("/health").status_code == 200
        finally:
            held.close()
        assert client.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 200


# =============================================================== 6. start-up


@requires_postgres
def test_an_unmigrated_database_stops_start_up_and_is_never_migrated_by_the_service(
    pdftotext, providers, pg
) -> None:
    from sqlalchemy import text

    pg_support.assert_disposable_target(pg)
    with pg.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))
    try:
        with pytest.raises(SystemFailure, match="not migrated"):
            create_openai_app(make_settings("postgres", pg))
        with pytest.raises(SystemFailure, match="not migrated"):
            create_app(make_settings("postgres", pg))
        # The service applied nothing: the database is exactly as it was left.
        with pg.connect() as connection:
            assert connection.execute(text("SELECT to_regclass('public.conversations')")).scalar() is None
            assert connection.execute(text("SELECT to_regclass('public.alembic_version')")).scalar() is None
    finally:
        pg_support.reset_to_head(pg)


@requires_postgres
# 0003 is the previous revision (migrate first, then deploy); 0005 a newer one this release has not seen.
# (The supported revision itself is the one that must start: it is not in this list.)
@pytest.mark.parametrize("revision", ["0000", "0001", "0002", "0003", "0005", "head"])
def test_a_schema_revision_other_than_the_supported_one_stops_start_up(
    pdftotext, providers, pg, revision: str
) -> None:
    from sqlalchemy import text

    with pg.begin() as connection:
        connection.execute(text("UPDATE alembic_version SET version_num = :v"), {"v": revision})
    try:
        with pytest.raises(SystemFailure, match="not the revision this release supports"):
            create_openai_app(make_settings("postgres", pg))
    finally:
        pg_support.reset_to_head(pg)


@requires_postgres
def test_an_unreachable_database_stops_start_up_it_does_not_fall_back_to_memory(
    pdftotext, providers, pg, logs
) -> None:
    dead = TcpProxy(pg.url.host, pg.url.port)  # a free port with nothing listening
    settings = make_settings(
        "postgres", pg, database_url=url_with_password(pg, port=dead.port), database_connect_timeout_seconds=1
    )
    started = time.monotonic()
    with pytest.raises(SystemFailure) as raised:
        create_openai_app(settings)
    assert time.monotonic() - started < 10
    assert "unreachable" in str(raised.value)
    assert PASSWORD not in str(raised.value) and str(dead.port) not in str(raised.value)
    assert raised.value.__cause__ is None and raised.value.__suppress_context__
    with pytest.raises(SystemFailure):
        create_app(settings)
    assert PASSWORD not in logs.text()


@requires_postgres
def test_the_engine_is_released_when_start_up_fails_after_it_was_built(
    pdftotext, providers, pg, monkeypatch
) -> None:
    from dask.infrastructure.persistence import postgres_conversations as module

    built = []
    original = module.create_conversation_engine

    def spy(*args, **kwargs):
        engine = original(*args, **kwargs)
        built.append(engine)
        return engine

    monkeypatch.setattr(module, "create_conversation_engine", spy)
    monkeypatch.setattr(wiring, "build_stack", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        create_openai_app(make_settings("postgres", pg))
    assert len(built) == 1
    assert connections_of_service(pg) == 0, "start-up failed but pooled connections were left open"


def connections_of_service(admin) -> int:
    from sqlalchemy import text

    with admin.connect() as connection:
        return connection.execute(
            text("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'dask-conversations'")
        ).scalar_one()


@requires_postgres
def test_shutdown_disposes_the_engine(pdftotext, providers, pg) -> None:
    with served("postgres", pg) as client:
        ready(client)
        cid = start_conversation(client)
        assert chat(client, cid).status_code == 200
        assert connections_of_service(pg) >= 1
    assert connections_of_service(pg) == 0


@requires_postgres
def test_an_application_given_its_own_conversation_service_does_not_own_its_engine(
    pdftotext, providers, pg
) -> None:
    from dask.composition_root.wiring import build_conversation_service
    from dask.infrastructure.persistence.postgres_conversations import (
        PostgresConversationRepository,
        create_conversation_engine,
    )

    engine = create_conversation_engine(pg.url.render_as_string(hide_password=False))
    try:
        service = build_conversation_service(repository=PostgresConversationRepository(engine))
        with TestClient(create_app(make_settings("memory"), conversations=service)) as client:
            assert client.post(CONVERSATIONS, headers=headers(OWNER)).status_code == 201
        # The caller's engine is still usable after the application shut down.
        assert len(service.list_owned(OWNER)) == 1
    finally:
        engine.dispose()


# ================================================================ 7. logging


@requires_postgres
def test_no_log_line_carries_the_url_the_password_a_question_or_sql(
    pdftotext, providers, pg, logs
) -> None:
    """Across success, rejection and every failure path, at the most verbose log level."""
    from sqlalchemy import text

    proxy = TcpProxy(pg.url.host, pg.url.port)
    proxy.start()
    try:
        url = url_with_password(pg, port=proxy.port)
        settings = make_settings(
            "postgres", pg, database_url=url, database_lock_timeout_ms=300,
            database_statement_timeout_ms=300, database_connect_timeout_seconds=1,
        )
        with running(settings) as client:
            ready(client)
            cid = client.post(CONVERSATIONS, headers=headers(SENTINEL_OWNER)).json()["conversation_id"]
            assert chat(client, cid, SENTINEL_QUESTION, owner=SENTINEL_OWNER).status_code == 200
            client.get(f"{CONVERSATIONS}/{cid}", headers=headers(SENTINEL_OWNER))
            # a rejected input
            client.post(
                CHAT, headers={**headers(SENTINEL_OWNER), "Content-Type": "application/json"},
                content=json.dumps(
                    {"conversation_id": cid, "turn_id": "t", "query": SENTINEL_QUESTION + "\x00"}
                ).encode(),
            )
            # a lock timeout and a statement timeout
            with pg.connect() as holder:
                holder.execute(text("SELECT 1 FROM conversations WHERE conversation_id = :c FOR UPDATE"), {"c": cid})
                chat(client, cid, SENTINEL_QUESTION, owner=SENTINEL_OWNER)
                holder.rollback()
            with pg.connect() as holder:
                holder.execute(text("LOCK TABLE messages IN ACCESS EXCLUSIVE MODE"))
                client.get(f"{CONVERSATIONS}/{cid}", headers=headers(SENTINEL_OWNER))
                holder.rollback()
            # an outage
            proxy.stop()
            chat(client, cid, SENTINEL_QUESTION, owner=SENTINEL_OWNER)
            client.delete(f"{CONVERSATIONS}/{cid}", headers=headers(SENTINEL_OWNER))
    finally:
        proxy.stop()
    with pytest.raises(SystemFailure):  # a failed start-up
        create_openai_app(settings)

    output = logs.text()
    assert len(logs.records) > 10 and logs.system_failures(), "the scenario did not log what it should"
    for forbidden in (
        PASSWORD,
        url,
        f":{proxy.port}",
        SENTINEL_QUESTION,
        "SENTINEL-QUESTION",
        SENTINEL_OWNER,
        "INSERT INTO",
        "SELECT ",
        "FOR UPDATE",
        "UPDATE turns",
        "parameters",
    ):
        assert forbidden not in output, f"{forbidden!r} appeared in the logs"
