"""`/api/v1` over the assembled M2 path — `api-specification.md` §3-§7.

The stack is the production one, wired by the Composition Root, with two
deterministic stand-ins:

    embedding   a hash-based encoder (the one `test_wiring.py` uses)
    LLM         a scripted provider — no credential, no network, no cost

Everything else — retrieval, the evidence-sufficiency stage, prompt building,
output validation, citation construction, the API Response Mapper and §33
message persistence — is the real code. What these tests check is the external
contract and the boundaries around it, not answer quality (F-012's subject).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass

import pytest
from fastapi.testclient import TestClient

from tests_app.turns import new_turn_id
from dask.api.app import create_app
from dask.api.schemas import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.ai.input import AIInput
from dask.ai.retrieval.contextualization import build_contextualization_prompt
from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.application.chat import ChatUseCase
from dask.composition_root import Settings
from dask.composition_root.wiring import build_chat_use_case, build_stack
from dask.conversation.service import ConversationService
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

OWNER = "owner_123"
OTHER_OWNER = "owner_456"

# The fixed instruction text every §34 contextualization prompt starts with.
CONTEXTUALIZATION_PROMPT_PREFIX = build_contextualization_prompt(
    AIInput(original_query="-")
).split("\n", 1)[0]


# ------------------------------------------------------------------ doubles


class HashEmbedding:
    """Deterministic stand-in: lexical overlap raises the cosine score, which
    is enough to make ranking observable without downloading a model."""

    dimension = 64

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for token in text.split():
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            counts[digest[0] % self.dimension] += 1.0
        if not any(counts):
            counts[0] = 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]) -> Sequence[Sequence[float]]:
        return [self._vector(text) for text in texts]

    def embed_query(self, text: str) -> Sequence[float]:
        return self._vector(text)


class ScriptedLLM:
    """Cites every `evidence_id` the prompt offered, parsed from the prompt.

    Reading the ids back out of the rendered prompt keeps the citation a genuine
    function of the retrieval that happened; a hard-coded id would test nothing.

    A follow-up question also sends the §34 contextualization prompt through the
    same `LLMPort`. That one is answered from `contextualized` — `None` means
    "context not used" (Case C) — and recorded separately, so a test can tell
    the two calls apart.
    """

    def __init__(
        self,
        answer: str = "귀사 시간은 오후 10시입니다.",
        *,
        contextualized: str | None = None,
    ) -> None:
        self.answer = answer
        self.contextualized = contextualized
        self.calls = 0
        self.contextualization_prompts: list[str] = []
        self.generation_prompts: list[str] = []

    def generate(self, prompt: str) -> str:
        self.calls += 1
        if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX):
            self.contextualization_prompts.append(prompt)
            return json.dumps(
                {
                    "uses_context": self.contextualized is not None,
                    "contextualized_query": self.contextualized,
                }
            )
        self.generation_prompts.append(prompt)
        ids = [
            line.split("id=", 1)[1].split(" ", 1)[0].rstrip(">")
            for line in prompt.splitlines()
            if line.startswith("<<<EVIDENCE id=")
        ]
        return json.dumps({"answer": self.answer, "evidence_ids": ids})


class ExplodingLLM:
    """A provider that fails the way §31 says a provider failure must surface."""

    def __init__(self) -> None:
        self.calls = 0

    def generate(self, prompt: str) -> str:
        self.calls += 1
        raise SystemFailure(FailedComponent.LLM, "provider timeout after 30s")


@dataclass(frozen=True, slots=True)
class FakeChunk:
    chunk_id: str
    document_id: str
    content: str


# The internal identifiers are deliberately unlike every published field. If
# `document_id` were `academic-calendar-2026` while `source_name` were
# `academic-calendar-2026.pdf`, the "no internal identifier leaks" test below
# would fail on the filename and prove nothing either way.
PDF_ENTRY = (
    FakeChunk("c-pdf-1", "doc-7f3a91", "생활관 귀사 시간은 오후 10시이다"),
    {
        "source": SourceRef(
            source_type="PDF",
            title="2026학년도 연간 학사일정 안내",
            source_name="academic-calendar-2026.pdf",
            source_uri="https://example.test/calendar.pdf",
        ),
        "source_location": PageLocation(page=2, span=CharSpan(0, 20)),
    },
)

HWP_ENTRY = (
    FakeChunk("c-hwp-1", "doc-2b5ce4", "방과후 수강료 납부 기한 안내"),
    {
        "source": SourceRef(
            source_type="HWP",
            title="방과후 수강료 안내",
            source_name="afterschool-fee-2026.hwp",
        ),
        "source_location": SectionLocation(
            section=0, stream="BodyText/Section0", span=CharSpan(0, 15)
        ),
    },
)


# ------------------------------------------------------------------ wiring


def build_client(
    settings: Settings,
    conversations: ConversationService,
    *,
    entries=(PDF_ENTRY,),
    llm=None,
    configure_generation: bool = True,
) -> TestClient:
    index = InMemoryExactSearchIndex()
    provider = llm if llm is not None else ScriptedLLM()
    stack = build_stack(
        settings,
        embedding=HashEmbedding(),
        search_index=index,
        llm=provider if configure_generation else None,
    )
    if entries:
        chunks = [chunk for chunk, _ in entries]
        metadata = [meta for _, meta in entries]
        index.index(
            chunks,
            HashEmbedding().embed_documents([chunk.content for chunk in chunks]),
            metadata,
        )
    index.mark_ready()
    chat = build_chat_use_case(conversations, stack.pipeline, settings=settings)
    client = TestClient(
        create_app(settings, conversations=conversations, chat=chat),
        raise_server_exceptions=False,
    )
    client.llm = provider  # type: ignore[attr-defined]
    return client


@pytest.fixture
def chat_client(settings, conversations) -> TestClient:
    """A stack that retrieves one PDF chunk — the grounded path."""
    return build_client(settings, conversations)


@pytest.fixture
def empty_client(settings, conversations) -> TestClient:
    """A ready index with nothing in it — the insufficient-evidence path."""
    return build_client(settings, conversations, entries=())


def owner(owner_id: str = OWNER) -> dict[str, str]:
    return {OWNER_ID_HEADER: owner_id}


def new_conversation(client: TestClient, owner_id: str = OWNER) -> str:
    response = client.post("/api/v1/conversations", headers=owner(owner_id))
    assert response.status_code == 201
    return response.json()["conversation_id"]


# ----------------------------------------------------------- conversations


def test_create_conversation_returns_201_with_a_server_generated_id(
    client: TestClient,
) -> None:
    response = client.post("/api/v1/conversations", headers=owner())
    assert response.status_code == 201
    body = response.json()
    assert set(body) == {"conversation_id", "created_at", "title"}
    # No question yet, so no title (§4.9).
    assert body["title"] is None
    assert body["conversation_id"].startswith("conv_")
    assert body["created_at"]


def test_conversation_ids_are_unique(client: TestClient) -> None:
    first = new_conversation(client)
    second = new_conversation(client)
    assert first != second


def test_a_caller_cannot_choose_the_conversation_id(client: TestClient) -> None:
    # NFR-S01: the identifier is server-generated, so a supplied one is not
    # merely rejected — it has no way in.
    response = client.post(
        "/api/v1/conversations", headers=owner(), json={"conversation_id": "conv_mine"}
    )
    assert response.status_code == 201
    assert response.json()["conversation_id"] != "conv_mine"


def test_get_conversation_returns_the_created_one(client: TestClient) -> None:
    created = client.post("/api/v1/conversations", headers=owner()).json()
    response = client.get(
        f"/api/v1/conversations/{created['conversation_id']}", headers=owner()
    )
    assert response.status_code == 200
    assert response.json() == created


def test_get_conversation_does_not_expose_owner_or_messages(
    client: TestClient,
) -> None:
    # api-specification.md §4.2: the message list is not part of this endpoint.
    conversation_id = new_conversation(client)
    body = client.get(f"/api/v1/conversations/{conversation_id}", headers=owner()).json()
    assert set(body) == {"conversation_id", "created_at", "title"}
    assert OWNER not in client.get(
        f"/api/v1/conversations/{conversation_id}", headers=owner()
    ).text


def test_unknown_conversation_is_conversation_not_found(client: TestClient) -> None:
    response = client.get("/api/v1/conversations/conv_missing", headers=owner())
    assert response.status_code == 404
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_NOT_FOUND


def test_another_owner_is_forbidden(client: TestClient) -> None:
    # FR-C02 / NFR-S02 logical isolation.
    conversation_id = new_conversation(client, OWNER)
    response = client.get(
        f"/api/v1/conversations/{conversation_id}", headers=owner(OTHER_OWNER)
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_FORBIDDEN


def test_another_owners_conversation_is_never_returned(client: TestClient) -> None:
    mine = new_conversation(client, OWNER)
    theirs = new_conversation(client, OTHER_OWNER)
    assert (
        client.get(f"/api/v1/conversations/{theirs}", headers=owner(OWNER)).status_code
        == 403
    )
    assert (
        client.get(f"/api/v1/conversations/{mine}", headers=owner(OTHER_OWNER)).status_code
        == 403
    )


# ------------------------------------------------------------- X-Owner-Id


def test_missing_owner_header_is_invalid_request_on_create(client: TestClient) -> None:
    response = client.post("/api/v1/conversations")
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def test_missing_owner_header_is_invalid_request_on_get(client: TestClient) -> None:
    conversation_id = new_conversation(client)
    response = client.get(f"/api/v1/conversations/{conversation_id}")
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def test_missing_owner_header_is_invalid_request_on_chat(
    chat_client: TestClient,
) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.post(
        "/api/v1/chat", json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"}
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def test_blank_owner_header_is_rejected(client: TestClient) -> None:
    response = client.post("/api/v1/conversations", headers=owner("   "))
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


# ------------------------------------------------------- chat: happy paths


def test_grounded_answer_returns_200(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "생활관 귀사 시간이 언제야?"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["result_type"] == "GROUNDED_ANSWER"
    assert body["answer"]
    assert body["conversation_id"] == conversation_id
    assert set(body) == {"conversation_id", "answer", "result_type", "citations"}


def test_grounded_answer_carries_at_least_one_citation(chat_client: TestClient) -> None:
    # System-Architecture §30 cardinality, observed at the boundary.
    conversation_id = new_conversation(chat_client)
    body = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    ).json()
    assert len(body["citations"]) >= 1


def test_insufficient_evidence_is_a_200_not_an_error(empty_client: TestClient) -> None:
    # §31 / Invariant 18: a normal domain result. Converting it into 404/422/500
    # is forbidden by api-specification.md §5.2.
    conversation_id = new_conversation(empty_client)
    response = empty_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "답이 없는 질문"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["result_type"] == "INSUFFICIENT_EVIDENCE"
    assert body["answer"]
    assert body["conversation_id"] == conversation_id
    assert set(body) == {"conversation_id", "answer", "result_type", "citations"}


def test_insufficient_evidence_carries_no_citations(empty_client: TestClient) -> None:
    conversation_id = new_conversation(empty_client)
    body = empty_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "답이 없는 질문"},
    ).json()
    assert body["citations"] == []


def test_the_provider_is_not_called_on_the_insufficient_path(
    empty_client: TestClient,
) -> None:
    # F-007 rule 4 / F-009 AC: not called, not "called and discarded".
    conversation_id = new_conversation(empty_client)
    empty_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"},
    )
    assert empty_client.llm.calls == 0


# --------------------------------------------------------- chat: citations


def _first_citation(client: TestClient, query: str = "귀사 시간") -> dict:
    conversation_id = new_conversation(client)
    body = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": query},
    ).json()
    return body["citations"][0]


def test_citation_exposes_exactly_the_published_fields(chat_client: TestClient) -> None:
    assert set(_first_citation(chat_client)) == {
        "title",
        "source_name",
        "source_type",
        "source_uri",
        "location",
        "excerpt",
    }


def test_pdf_citation_maps_to_a_physical_page(chat_client: TestClient) -> None:
    citation = _first_citation(chat_client)
    assert citation["location"] == {"type": "page", "page": 2}
    assert citation["source_type"] == "PDF"


def test_hwp_citation_location_is_null(settings, conversations) -> None:
    client = build_client(settings, conversations, entries=(HWP_ENTRY,))
    citation = _first_citation(client, "방과후 수강료")
    assert citation["source_type"] == "HWP"
    assert citation["location"] is None


def test_hwp_parser_stream_never_reaches_the_response(settings, conversations) -> None:
    client = build_client(settings, conversations, entries=(HWP_ENTRY,))
    conversation_id = new_conversation(client)
    text = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "방과후 수강료"},
    ).text
    assert "BodyText" not in text
    assert "Section0" not in text


def test_title_survives_from_indexing_to_the_api_response(
    chat_client: TestClient,
) -> None:
    # The regression this slice exists to prevent: the title was produced at
    # indexing time and dropped before it could be displayed.
    citation = _first_citation(chat_client)
    assert citation["title"] == "2026학년도 연간 학사일정 안내"
    assert citation["source_name"] == "academic-calendar-2026.pdf"


def test_absent_source_uri_is_null(settings, conversations) -> None:
    client = build_client(settings, conversations, entries=(HWP_ENTRY,))
    assert _first_citation(client, "방과후 수강료")["source_uri"] is None


def test_internal_identifiers_never_reach_the_response(chat_client: TestClient) -> None:
    # api-specification.md §6.3. Checked against the raw text so that a field
    # added anywhere in the payload would be caught, not just inside a citation.
    conversation_id = new_conversation(chat_client)
    text = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    ).text
    for internal in (
        "evidence_id",
        "ev-001",
        "chunk_id",
        "c-pdf-1",
        "document_id",
        "doc-7f3a91",
        "retrieval_score",
        "span",
        "char_start",
    ):
        assert internal not in text, internal


def test_the_response_names_the_conversation_it_belongs_to(
    chat_client: TestClient,
) -> None:
    # A caller with several turns in flight attributes an answer by this field
    # rather than by request order.
    first = new_conversation(chat_client)
    second = new_conversation(chat_client)
    for conversation_id in (first, second):
        body = chat_client.post(
            "/api/v1/chat",
            headers=owner(),
            json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
        ).json()
        assert body["conversation_id"] == conversation_id


def test_the_excerpt_is_the_cited_evidence_text(chat_client: TestClient) -> None:
    # api-specification.md §6.4: the whole cited evidence, source-derived,
    # whitespace-normalized — not a summary and not cut.
    citation = _first_citation(chat_client)
    assert citation["excerpt"] == " ".join(PDF_ENTRY[0].content.split())


def test_only_the_excerpt_carries_evidence_text(chat_client: TestClient) -> None:
    # The evidence text appears once, as the excerpt — never as a raw chunk
    # field, and the chunk identity does not travel with it.
    conversation_id = new_conversation(chat_client)
    text = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    ).text
    assert text.count(PDF_ENTRY[0].content) == 1
    assert PDF_ENTRY[0].chunk_id not in text
    assert PDF_ENTRY[0].document_id not in text


# ------------------------------------------------------ chat: refusals


def test_chat_on_an_unknown_conversation_is_404(chat_client: TestClient) -> None:
    response = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": "conv_missing", "turn_id": new_turn_id(), "query": "질문"},
    )
    assert response.status_code == 404
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_NOT_FOUND
    assert chat_client.llm.calls == 0


def test_chat_for_another_owner_is_403_and_runs_no_pipeline(
    chat_client: TestClient,
) -> None:
    conversation_id = new_conversation(chat_client, OWNER)
    response = chat_client.post(
        "/api/v1/chat",
        headers=owner(OTHER_OWNER),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"},
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == ErrorCode.CONVERSATION_FORBIDDEN
    assert chat_client.llm.calls == 0


@pytest.mark.parametrize(
    "payload",
    [
        {"conversation_id": "conv_x"},
        {"turn_id": new_turn_id(), "query": "질문"},
        {"conversation_id": "conv_x", "turn_id": new_turn_id(), "query": ""},
        {"conversation_id": "conv_x", "turn_id": new_turn_id(), "query": "   "},
        {"conversation_id": "", "turn_id": new_turn_id(), "query": "질문"},
        {"conversation_id": "conv_x", "turn_id": new_turn_id(), "query": 7},
        {},
    ],
)
def test_invalid_chat_requests_are_400(chat_client: TestClient, payload: dict) -> None:
    response = chat_client.post("/api/v1/chat", headers=owner(), json=payload)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def test_validation_failure_is_400_and_never_422(chat_client: TestClient) -> None:
    # api-specification.md §7.4: FastAPI's own 422 is not part of the contract.
    response = chat_client.post("/api/v1/chat", headers=owner(), json={})
    assert response.status_code == 400


def test_a_non_json_body_is_400(chat_client: TestClient) -> None:
    response = chat_client.post(
        "/api/v1/chat",
        headers={**owner(), "Content-Type": "application/json"},
        content=b"not json",
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


@pytest.mark.parametrize("content_type", [None, "text/plain"])
def test_chat_requires_application_json(
    chat_client: TestClient, content_type: str | None
) -> None:
    conversation_id = new_conversation(chat_client)
    headers = owner()
    if content_type is not None:
        headers["Content-Type"] = content_type
    response = chat_client.post(
        "/api/v1/chat",
        headers=headers,
        content=json.dumps({"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"}),
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


def test_top_k_is_not_an_api_parameter(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    response = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간", "top_k": 3},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST


# ------------------------------------------------- chat: system failures


def test_a_provider_failure_is_a_sanitized_500(settings, conversations) -> None:
    client = build_client(settings, conversations, llm=ExplodingLLM())
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    assert response.status_code == 500
    assert response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    # Invariant 19 and NFR-U03.
    assert "INSUFFICIENT_EVIDENCE" not in response.text
    assert "provider timeout" not in response.text
    assert "Traceback" not in response.text
    assert FailedComponent.LLM not in response.text


def test_chat_without_generation_configured_is_a_sanitized_500(
    settings, conversations
) -> None:
    # §42 leaves the provider open, so a deployment may legitimately have none.
    # That is an operator state, not a caller error and not a domain result.
    client = build_client(settings, conversations, configure_generation=False)
    conversation_id = new_conversation(client)
    response = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    assert response.status_code == 500
    assert response.json()["error"]["code"] == ErrorCode.INTERNAL_ERROR
    assert "INSUFFICIENT_EVIDENCE" not in response.text
    assert "LLMPort" not in response.text


def test_unconfigured_generation_still_enforces_conversation_ownership(
    settings, conversations
) -> None:
    client = build_client(settings, conversations, configure_generation=False)
    conversation_id = new_conversation(client)

    missing = client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": "conv_missing", "turn_id": new_turn_id(), "query": "질문"},
    )
    forbidden = client.post(
        "/api/v1/chat",
        headers=owner(OTHER_OWNER),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "질문"},
    )

    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == ErrorCode.CONVERSATION_NOT_FOUND
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == ErrorCode.CONVERSATION_FORBIDDEN


# ------------------------------------------------------------ correlation


def test_every_response_carries_a_request_id(chat_client: TestClient) -> None:
    conversation_id = new_conversation(chat_client)
    ok = chat_client.post(
        "/api/v1/chat",
        headers=owner(),
        json={"conversation_id": conversation_id, "turn_id": new_turn_id(), "query": "귀사 시간"},
    )
    failed = chat_client.get("/api/v1/conversations/conv_missing", headers=owner())
    assert ok.headers["X-Request-ID"]
    assert failed.headers["X-Request-ID"]
    assert failed.json()["error"]["request_id"] not in ("", "-")


def test_request_ids_differ_between_requests(chat_client: TestClient) -> None:
    first = chat_client.post("/api/v1/conversations", headers=owner())
    second = chat_client.post("/api/v1/conversations", headers=owner())
    assert first.headers["X-Request-ID"] != second.headers["X-Request-ID"]
