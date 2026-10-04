"""M2 end-to-end — the whole user journey over HTTP.

This file verifies that the M2 components already merged to `main` connect, as
a user would drive them, through the **real** FastAPI application:

    create_openai_app
      → POST   /api/v1/documents          register two documents
      → GET    /api/v1/documents/{id}      read one back
      → POST   /api/v1/conversations       start a conversation
      → POST   /api/v1/chat                first question  → GROUNDED_ANSWER
      → POST   /api/v1/chat                follow-up       → §34 Case B
      → GET    /api/v1/conversations       list
      → DELETE /api/v1/conversations/{id}  delete
      → GET / POST                          gone, per api-specification §4.7

It is **not** a second unit-test layer. Every component here already has its own
tests (`test_document_api.py`, `test_api_v1.py`, `test_conversation_api.py`,
`test_conversation_context.py`, `test_runtime_composition.py`); what none of them
has is one continuous journey that crosses the HTTP boundary at every step. No
service or use-case method is called directly.

Two layers
----------
**A. Deterministic** (runs in CI, always). Exactly two boundaries are replaced,
at the production factories that build them:

    dask.composition_root.wiring.build_embedding  → a hash encoder
    dask.api.app.build_openai_llm                 → a scripted provider

Everything `create_openai_app` assembles around those — the P0 parser, the C0
chunker, the exact search index, the publication cell, the document registry,
retrieval, evidence sufficiency, query contextualization, generation, output
validation, citation construction, the API Response Mapper, message persistence,
the router, the error handlers and the correlation middleware — is production
code. `pdftotext` is the real P0 tool, and the requirement is the production
parser's own: this suite **fails** rather than skips when the environment cannot
satisfy it, because a skip would let CI report green for a journey that never
ran.

**B. Real provider** (opt-in, costs money). The same journey on the real
embedding model and the real configured provider. Skipped while
`DASK_SMOKE_E2E` is unset — and, once it is set, failing rather than skipping on
missing configuration, so "asked for the smoke, got green, ran nothing" is not a
reachable outcome either. It asserts HTTP status, response schema, `result_type`
and the citation invariants — never the model's prose, which is F-012's subject.

Two scope notes, both deliberate
--------------------------------
*The "no evidence" case is its own test.* Evidence Sufficiency is
presence-based (service baseline §2.4): with documents in the index, an
unrelated question still retrieves `top_k` chunks and is judged `SUFFICIENT`.
That is a known, owned cost (F-009 decides the algorithm, F-012 measures the
cost), so `INSUFFICIENT_EVIDENCE` is exercised the only way the contract allows
— against a ready, empty Knowledge Base — rather than by weakening the policy to
fit one journey.

*Citations are matched by their published fields.* `api-specification.md` §6.3
keeps `document_id` out of `CitationResponse` on purpose, so a citation is tied
back to a registered document through `(title, source_name, source_type)`, which
is what the external contract actually exposes.
"""

from __future__ import annotations

import functools
import json
import os
from collections.abc import Sequence

import pytest
from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.ai.input import TurnRole
from dask.api import app as app_module
from dask.api.schemas import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.composition_root import Settings, load_settings
from dask.composition_root import wiring
from dask.api.app import create_openai_app
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import DocumentParseError
from tests_app.test_api_v1 import HashEmbedding, ScriptedLLM
from tests_app.test_document_api import make_pdf
from tests_app.conftest import TEST_ADMIN_HEADER, TEST_ADMIN_SECRET

OWNER = "owner_e2e"
OTHER_OWNER = "owner_e2e_other"

CONVERSATIONS = "/api/v1/conversations"
DOCUMENTS = "/api/v1/documents"
CHAT = "/api/v1/chat"

# Two documents with disjoint vocabulary, so the hash encoder's ranking is a
# genuine consequence of the question rather than an accident.
CURFEW = {
    "title": "2026학년도 생활관 안내",
    "source_name": "2026학년도_생활관_안내.pdf",
    "content": make_pdf("dormitory curfew is ten pm on weekdays"),
}
EXAM = {
    "title": "2026학년도 1학기 고사 안내",
    "source_name": "2026학년도_1학기_고사_안내.pdf",
    "content": make_pdf("midterm examination begins april twentieth"),
}

FIRST_QUESTION = "dormitory curfew"
FOLLOW_UP = "weekends"
REWRITTEN = "dormitory curfew weekends"

# The four fields `api-specification.md` §4.4 / §4.5 publish, and the five §6.1
# publishes. Written out so a field appearing or disappearing fails here.
DOCUMENT_FIELDS = {"document_id", "title", "source_name", "source_type"}
CITATION_FIELDS = {"title", "source_name", "source_type", "source_uri", "location", "excerpt"}
CHAT_FIELDS = {"conversation_id", "answer", "result_type", "citations"}
CONVERSATION_FIELDS = {"conversation_id", "created_at", "title"}

# §6.3 / §4.5: these are not merely removed from the response, they are absent
# from the published types. A journey is the place a leak would actually show.
INTERNAL_FIELDS = {
    "document_id",  # in a *citation*; §4.5 is the only route that exposes it
    "evidence_id",
    "chunk_id",
    "chunk_content",
    "content",
    "score",
    "retrieval_score",
    "span",
    "stream",
    "section",
    "owner_id",
    "messages",
    "content_hash",
    "sha256",
}


# ------------------------------------------------------------------ doubles


class RecordingEmbedding(HashEmbedding):
    """The hash encoder, plus a record of every query text retrieval embedded.

    That record is what makes "the contextualized query was really used" an
    observation rather than a claim about a field: §34 Case B is applied only if
    the *rewrite* is what reached the encoder.
    """

    def __init__(self) -> None:
        self.queries: list[str] = []

    def embed_query(self, text: str) -> Sequence[float]:
        self.queries.append(text)
        return super().embed_query(text)


# ------------------------------------------------------------------ fixtures


def e2e_settings(**overrides) -> Settings:
    base = {
        "app_name": "d-ask-e2e",
        "environment": "test",
        "log_level": "WARNING",
        # No corpus: the index starts as a ready, empty Knowledge Base and every
        # document enters through the Document API — which is how a user does it
        # (service baseline §2.10).
        "corpus_manifest_path": None,
        "admin_bearer_secret": TEST_ADMIN_SECRET,
    }
    return Settings(**{**base, **overrides})


@functools.cache
def p0_parser_requirement_error() -> str | None:
    """Ask the **production** parser whether this environment can parse a PDF.

    The requirement is not restated here. `P0CompatibleParser` owns it — the
    pinned `pdftotext` version is part of P0 reproducibility, and its gate
    (`shutil.which` plus a `-v` banner probe) already decides binary presence
    *and* version. So this runs one real parse through the production parser
    that `build_parser` assembles and reports whatever that gate says, which is
    exactly the judgement the Document API will make on the first upload.

    Returns the parser's own message, or `None` when the environment is usable.
    """
    probe = SourceDocument(
        document_id="e2e-preflight",
        source_type="PDF",
        title="preflight",
        source_name="preflight.pdf",
        content=make_pdf("preflight"),
    )
    try:
        wiring.build_parser(e2e_settings()).parse(probe)
    except DocumentParseError as error:
        return str(error)
    return None


@pytest.fixture
def pdftotext() -> None:
    """Fail — never skip — when the deterministic E2E cannot actually run.

    A skip here would let CI report green while the M2 journey never executed,
    which is the one outcome this file exists to prevent. The environment is a
    prerequisite of the suite, not an option it degrades around.
    """
    error = p0_parser_requirement_error()
    if error is not None:
        pytest.fail(
            "the deterministic M2 E2E needs a P0-compatible pdftotext and this "
            f"environment does not provide one: {error}\n"
            "Install the pinned poppler-utils build (see "
            "`dask.infrastructure.parsing.p0_compatible`, which owns the "
            "requirement) before running this suite.",
            pytrace=False,
        )


@pytest.fixture
def providers(monkeypatch):
    """Replace only the two external boundaries, at their production factories.

    Everything `create_openai_app` builds around them is the real thing. The
    same technique `test_runtime_composition.py` uses, with the embedding
    wrapped so query texts are observable.
    """
    state = {"embedding": RecordingEmbedding(), "llm": ScriptedLLM()}
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: state["embedding"])
    monkeypatch.setattr(app_module, "build_openai_llm", lambda settings: state["llm"])
    return state


@pytest.fixture
def client(pdftotext, providers) -> TestClient:
    """The real application, started the way a deployment starts it."""
    result = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    result.headers.update(TEST_ADMIN_HEADER)
    return result


# ------------------------------------------------------------------ helpers


def headers(owner_id: str = OWNER) -> dict[str, str]:
    return {OWNER_ID_HEADER: owner_id}


def admin_headers(client: TestClient) -> dict[str, str]:
    secret = client.app.state.settings.admin_bearer_secret
    assert secret is not None
    return {"Authorization": f"Bearer {secret}"}


def register(client: TestClient, document: dict):
    return client.post(
        DOCUMENTS,
        headers=admin_headers(client),
        data={"title": document["title"]},
        files={"file": (document["source_name"], document["content"], "application/pdf")},
    )


def start_conversation(client: TestClient, owner_id: str = OWNER) -> str:
    response = client.post(CONVERSATIONS, headers=headers(owner_id))
    assert response.status_code == 201, response.text
    return response.json()["conversation_id"]


def ask(client: TestClient, conversation_id: str, query: str, owner_id: str = OWNER):
    return client.post(
        CHAT,
        headers=headers(owner_id),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    )


def assert_error(response, status: int, code: ErrorCode) -> None:
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message", "request_id"}
    assert body["error"]["code"] == code


def assert_no_internal_fields(payload) -> None:
    """No internal identifier or evidence text anywhere in a chat response."""
    text = json.dumps(payload, ensure_ascii=False)
    for key in INTERNAL_FIELDS:
        assert f'"{key}"' not in text, f"{key} leaked into the response"


def published_identity(document: dict) -> tuple[str, str, str]:
    return (document["title"], document["source_name"], "PDF")


def citation_identity(citation: dict) -> tuple[str, str, str]:
    return (citation["title"], citation["source_name"], citation["source_type"])


def assert_grounded(body: dict, conversation_id: str, registered: set) -> None:
    """The §5.1 / §6 contract for one grounded answer."""
    assert set(body) == CHAT_FIELDS
    assert body["conversation_id"] == conversation_id
    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["answer"].strip()
    # System-Architecture §30, observed externally (api-specification §5.1).
    assert len(body["citations"]) >= 1
    for citation in body["citations"]:
        assert set(citation) == CITATION_FIELDS
        # §6.3: a citation is tied to a document by its published fields.
        assert citation_identity(citation) in registered
        assert citation["location"] == {
            "type": "page",
            "page": citation["location"]["page"],
        }
        assert citation["location"]["page"] >= 1
    assert_no_internal_fields(body)


def contextualization_input(prompt: str) -> dict:
    """The JSON data line of a §34 contextualization prompt."""
    return json.loads(prompt.rsplit("\n", 1)[1])


def generation_question(prompt: str) -> dict:
    """The `[질문]` JSON line of a grounded-ko-v2 generation prompt."""
    return json.loads(prompt.split("\n\n[질문]\n", 1)[1].split("\n", 1)[0])


def evidence_ids(prompt: str) -> list[str]:
    return [
        line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
        for line in prompt.splitlines()
        if line.startswith("<<<EVIDENCE id=")
    ]


# ==================================================== A. the full journey


def test_the_full_m2_user_journey_over_http(client: TestClient, providers) -> None:
    """Steps 1-11 and 15-17 of the M2 journey, in order, on one client.

    Step 12-14 (no evidence) is a separate test below: with documents indexed,
    presence-based sufficiency (§2.4) judges every question SUFFICIENT, and
    changing that to fit this journey would weaken production semantics.
    """
    llm = providers["llm"]
    embedding = providers["embedding"]

    # --- 1. the application started, with a ready, empty Knowledge Base -----
    health = client.get("/health")
    assert health.status_code == 200

    # --- 2. document registration ------------------------------------------
    created = register(client, CURFEW)
    assert created.status_code == 201, created.text
    curfew_body = created.json()
    assert set(curfew_body) == DOCUMENT_FIELDS
    assert curfew_body["document_id"].startswith("doc_")
    assert curfew_body["title"] == CURFEW["title"]
    assert curfew_body["source_name"] == CURFEW["source_name"]
    assert curfew_body["source_type"] == "PDF"

    exam_body = register(client, EXAM).json()
    assert exam_body["document_id"] != curfew_body["document_id"]

    registered = {published_identity(CURFEW), published_identity(EXAM)}

    # --- 3. reading a registered document back -----------------------------
    fetched = client.get(
        f"{DOCUMENTS}/{curfew_body['document_id']}", headers=admin_headers(client)
    )
    assert fetched.status_code == 200, fetched.text
    assert fetched.json() == curfew_body

    # --- 4. conversation creation ------------------------------------------
    conversation_id = start_conversation(client)
    assert conversation_id.startswith("conv_")

    # --- 5. the first question ---------------------------------------------
    first = ask(client, conversation_id, FIRST_QUESTION)
    assert first.status_code == 200, first.text

    # --- 6. retrieval ran, and generation saw what it found ----------------
    assert len(llm.generation_prompts) == 1
    assert len(evidence_ids(llm.generation_prompts[0])) >= 1
    # A first question has no context, so no contextualization call (§2.9).
    assert llm.contextualization_prompts == []
    assert embedding.queries[-1] == FIRST_QUESTION

    # --- 7. GROUNDED_ANSWER, and 8. citations tied to registered documents --
    body = first.json()
    assert_grounded(body, conversation_id, registered)
    assert published_identity(CURFEW) in {
        citation_identity(citation) for citation in body["citations"]
    }
    first_answer = body["answer"]

    # --- 9. a follow-up in the same conversation ---------------------------
    llm.contextualized = REWRITTEN
    follow_up = ask(client, conversation_id, FOLLOW_UP)
    assert follow_up.status_code == 200, follow_up.text
    assert_grounded(follow_up.json(), conversation_id, registered)

    # --- 10. the previous completed exchange, and only it, became context ---
    assert len(llm.contextualization_prompts) == 1
    supplied = contextualization_input(llm.contextualization_prompts[0])
    # Exact structure, not a substring search: turn count, order, role and
    # verbatim content all have to match, so an extra turn, a duplicate, a
    # swapped role or a truncated body fails here. N = 1 (service baseline
    # §2.9), so the one previous completed exchange is the whole history.
    assert supplied["history"] == [
        {"role": TurnRole.USER.value, "content": FIRST_QUESTION},
        {"role": TurnRole.ASSISTANT.value, "content": first_answer},
    ]
    # The current question is not part of its own context (§42.2) — it travels
    # as `current_question` only, and that equality plus the exact history above
    # is what rules it out of the turn list.
    assert supplied["current_question"] == FOLLOW_UP
    assert FOLLOW_UP not in {turn["content"] for turn in supplied["history"]}

    # --- 11. the contextualized query is what retrieval used ---------------
    assert embedding.queries[-1] == REWRITTEN
    assert generation_question(llm.generation_prompts[-1]) == {
        "original_query": FOLLOW_UP,
        "contextualized_query": REWRITTEN,
    }

    # An unrelated question still retrieves, because sufficiency is
    # presence-based (§2.4). Pinned here as the decided behaviour, not endorsed:
    # F-009 owns the judging algorithm and F-012 measures what this costs.
    llm.contextualized = None
    unrelated = ask(client, conversation_id, "점심 급식 메뉴")
    assert unrelated.status_code == 200
    assert unrelated.json()["result_type"] == "GROUNDED_ANSWER"

    # --- 15. the conversation list -----------------------------------------
    listed = client.get(CONVERSATIONS, headers=headers())
    assert listed.status_code == 200
    entries = listed.json()["conversations"]
    assert [entry["conversation_id"] for entry in entries] == [conversation_id]
    assert set(entries[0]) == CONVERSATION_FIELDS
    # Another owner sees nothing of it (§4.6).
    assert client.get(CONVERSATIONS, headers=headers(OTHER_OWNER)).json() == {
        "conversations": []
    }

    # --- 16. deletion -------------------------------------------------------
    deleted = client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=headers())
    assert deleted.status_code == 204
    assert deleted.content == b""

    # --- 17. everything afterwards fails the way §4.7 says ------------------
    calls_before = llm.calls
    assert_error(
        client.get(f"{CONVERSATIONS}/{conversation_id}", headers=headers()),
        404,
        ErrorCode.CONVERSATION_NOT_FOUND,
    )
    assert_error(
        ask(client, conversation_id, "다시 질문"), 404, ErrorCode.CONVERSATION_NOT_FOUND
    )
    assert_error(
        client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=headers()),
        404,
        ErrorCode.CONVERSATION_NOT_FOUND,
    )
    assert client.get(CONVERSATIONS, headers=headers()).json() == {"conversations": []}
    # No resurrection: the refused chat ran no pipeline, and a new conversation
    # starts empty rather than inheriting the deleted one's turns.
    assert llm.calls == calls_before
    fresh = start_conversation(client)
    assert fresh != conversation_id
    contextualizations_before = len(llm.contextualization_prompts)
    llm.contextualized = REWRITTEN
    assert ask(client, fresh, FOLLOW_UP).status_code == 200
    # The new conversation has no history at all — not the deleted one's. A
    # question with no context makes no contextualization call (§2.9), so the
    # count is unchanged and the deleted turns did not come back as context.
    assert len(llm.contextualization_prompts) == contextualizations_before
    assert embedding.queries[-1] == FOLLOW_UP  # asked as-is, not rewritten

    # The Knowledge Base is untouched by conversation deletion.
    assert client.get(
        f"{DOCUMENTS}/{curfew_body['document_id']}", headers=admin_headers(client)
    ).status_code == 200


# ============================================== A. no evidence (steps 12-14)


def test_a_ready_empty_knowledge_base_answers_insufficient_evidence(
    pdftotext, providers
) -> None:
    """Steps 12-14 — the one state in which this path is reachable.

    A ready index with nothing in it is the honest "no evidence exists" state
    (§2.3.2): loading is complete, the corpus is simply empty. Not-ready would be
    a SEARCH_STORE System Failure instead, which is a different observation.
    """
    client = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    conversation_id = start_conversation(client)

    response = ask(client, conversation_id, "생활관 귀사 시간이 언제인가요?")

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == CHAT_FIELDS
    assert body["conversation_id"] == conversation_id
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert body["answer"].strip()
    # api-specification §5.2 invariant.
    assert body["citations"] == []
    # §29 puts the judgement before generation, so the provider is never called.
    assert providers["llm"].calls == 0
    assert providers["llm"].generation_prompts == []
    assert_no_internal_fields(body)


def test_the_insufficient_path_is_a_domain_result_not_an_error(
    pdftotext, providers
) -> None:
    """§31 / Invariant 18: it stays a 200 and is never mapped onto an error."""
    client = TestClient(create_openai_app(e2e_settings()), raise_server_exceptions=False)
    conversation_id = start_conversation(client)

    response = ask(client, conversation_id, "오늘 급식 메뉴가 무엇인가요?")

    assert response.status_code == 200
    assert "error" not in response.json()
    # And the conversation survives it as a completed exchange.
    assert client.get(f"{CONVERSATIONS}/{conversation_id}", headers=headers()).status_code == 200


# =========================================== A. citations ↔ registered docs


def test_every_citation_resolves_to_a_registered_document(
    client: TestClient, providers
) -> None:
    """Step 8 in isolation, across both documents.

    The scripted provider cites every evidence block the prompt offered, so this
    asserts over whatever retrieval actually returned rather than over one
    hand-picked citation.
    """
    # The identities come back from the API, not from the local constants, so
    # this compares what the service published at registration against what it
    # published in the citation.
    registered = {
        (created["title"], created["source_name"], created["source_type"])
        for created in (register(client, CURFEW).json(), register(client, EXAM).json())
    }

    conversation_id = start_conversation(client)
    body = ask(client, conversation_id, "curfew examination").json()

    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["citations"]
    for citation in body["citations"]:
        assert citation_identity(citation) in registered
    # The count never exceeds what retrieval could have returned.
    assert len(body["citations"]) <= e2e_settings().retrieval_top_k


def test_a_citation_never_carries_the_document_id(client: TestClient) -> None:
    """§6.3 — `document_id` is a Document API identifier, not a citation field."""
    created = register(client, CURFEW).json()
    conversation_id = start_conversation(client)

    body = ask(client, conversation_id, FIRST_QUESTION).json()

    assert body["citations"]
    for citation in body["citations"]:
        assert "document_id" not in citation
    assert created["document_id"] not in json.dumps(body, ensure_ascii=False)


# ================================================ A. deletion (step 17)


def test_a_deleted_conversation_cannot_be_chatted_to(client: TestClient, providers) -> None:
    """Step 17 at the HTTP boundary — including that no message resurrects."""
    register(client, CURFEW)
    conversation_id = start_conversation(client)
    assert ask(client, conversation_id, FIRST_QUESTION).status_code == 200
    calls_after_one_turn = providers["llm"].calls

    assert client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=headers()).status_code == 204

    assert_error(
        ask(client, conversation_id, FOLLOW_UP), 404, ErrorCode.CONVERSATION_NOT_FOUND
    )
    # Ownership is checked before anything runs, so nothing reached the pipeline
    # and nothing was stored against the deleted conversation.
    assert providers["llm"].calls == calls_after_one_turn
    assert_error(
        client.get(f"{CONVERSATIONS}/{conversation_id}", headers=headers()),
        404,
        ErrorCode.CONVERSATION_NOT_FOUND,
    )


def test_another_owners_delete_does_not_remove_the_conversation(client: TestClient) -> None:
    """§4.7 — a 403 leaves the conversation intact and usable."""
    register(client, CURFEW)
    conversation_id = start_conversation(client)

    assert_error(
        client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=headers(OTHER_OWNER)),
        403,
        ErrorCode.CONVERSATION_FORBIDDEN,
    )

    assert ask(client, conversation_id, FIRST_QUESTION).status_code == 200


# ================================================ B. real-provider smoke


@pytest.mark.skipif(
    os.environ.get("DASK_SMOKE_E2E") != "1",
    reason="set DASK_SMOKE_E2E=1 (plus DASK_GENERATION_MODEL and the provider "
    "credential) to run the real-provider end-to-end smoke",
)
def test_the_real_runtime_serves_the_whole_journey_over_http() -> None:
    """The same journey on the real embedding model and the real provider.

    A wiring check, not an evaluation. It asserts HTTP status, response schema,
    `result_type` and the citation invariants; it makes **no claim** about the
    answers themselves — faithfulness and groundedness are F-012 / NFR-AI01
    subjects, and scoring them here would create a second, unowned source of
    generation scores.

    Credentials are read from the environment by the provider SDK. No secret is
    read, logged or stored by this file (NFR-S04 / NFR-S05); only variable
    *names* appear, and naming one ranks nothing (§42 leaves the provider open).

    Run it with, for example:

        DASK_SMOKE_E2E=1 \\
        DASK_GENERATION_MODEL=<the model this run exercises> \\
        OPENAI_API_KEY=... \\
        uv run pytest tests_app/test_m2_e2e.py -k real_runtime
    """
    # Past the opt-in, nothing is optional any more. `DASK_SMOKE_E2E=1` is a
    # caller saying "run the real thing", and a skip would answer that with a
    # green result for a smoke that never happened — the same silent-green hole
    # the deterministic half closes above. Missing configuration, a missing
    # extra and an unusable parser are therefore all failures here.
    missing: list[str] = []
    for module, extra in (("torch", "embedding"), ("openai", "generation-openai")):
        try:
            __import__(module)
        except ImportError:
            missing.append(f"the {extra!r} extra is not installed ({module} is missing)")

    parser_error = p0_parser_requirement_error()
    if parser_error is not None:
        missing.append(f"no P0-compatible pdftotext: {parser_error}")

    settings = load_settings()
    if settings.generation_model is None:
        # The value is not read here and never appears in a message; only the
        # variable name does (NFR-S04 / NFR-S05), and naming it ranks no
        # provider (§42).
        missing.append(
            "DASK_GENERATION_MODEL is not set — it has no default and must name "
            "the model this run exercises"
        )

    if missing:
        pytest.fail(
            "DASK_SMOKE_E2E=1 asked for the real-provider smoke, but this "
            "environment cannot run it:\n  - " + "\n  - ".join(missing),
            pytrace=False,
        )

    client = TestClient(create_openai_app(settings), raise_server_exceptions=False)

    # 2-3. A document enters through the API and is readable back.
    created = register(client, CURFEW)
    assert created.status_code in (201, 409), created.text
    if created.status_code == 201:
        document = created.json()
        assert set(document) == DOCUMENT_FIELDS
        fetched = client.get(
            f"{DOCUMENTS}/{document['document_id']}", headers=admin_headers(client)
        )
        assert fetched.status_code == 200
        assert fetched.json() == document

    # 4-8. First question.
    conversation_id = start_conversation(client)
    first = ask(client, conversation_id, "기숙사 귀사 시간은 언제인가요?")
    assert first.status_code == 200, first.text
    body = first.json()
    assert set(body) == CHAT_FIELDS
    assert body["conversation_id"] == conversation_id
    assert body["answer"].strip()
    assert body["result_type"] in ("GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE")
    if body["result_type"] == "GROUNDED_ANSWER":
        assert len(body["citations"]) >= 1
        for citation in body["citations"]:
            assert set(citation) == CITATION_FIELDS
            assert citation["title"]
            assert citation["source_name"]
            # PDF → a physical page; HWP → null (api-specification §6.2).
            if citation["location"] is not None:
                assert citation["location"]["type"] == "page"
                assert citation["location"]["page"] >= 1
    else:
        assert body["citations"] == []
    assert_no_internal_fields(body)

    # 9-11. Follow-up in the same conversation. The rewrite is the model's, so
    # only the contract is asserted — never the wording.
    follow_up = ask(client, conversation_id, "주말에는요?")
    assert follow_up.status_code == 200, follow_up.text
    follow_up_body = follow_up.json()
    assert set(follow_up_body) == CHAT_FIELDS
    assert follow_up_body["result_type"] in ("GROUNDED_ANSWER", "INSUFFICIENT_EVIDENCE")
    if follow_up_body["result_type"] == "GROUNDED_ANSWER":
        assert len(follow_up_body["citations"]) >= 1
    else:
        assert follow_up_body["citations"] == []

    # 15-17. List, delete, and the contract afterwards.
    listed = client.get(CONVERSATIONS, headers=headers())
    assert listed.status_code == 200
    assert conversation_id in {
        entry["conversation_id"] for entry in listed.json()["conversations"]
    }

    assert client.delete(f"{CONVERSATIONS}/{conversation_id}", headers=headers()).status_code == 204
    assert_error(
        client.get(f"{CONVERSATIONS}/{conversation_id}", headers=headers()),
        404,
        ErrorCode.CONVERSATION_NOT_FOUND,
    )
    assert_error(
        ask(client, conversation_id, "다시"), 404, ErrorCode.CONVERSATION_NOT_FOUND
    )
