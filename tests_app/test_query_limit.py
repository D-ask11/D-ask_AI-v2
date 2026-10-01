"""Public chat query limit — api-specification §4.3, NFR-S01 (M4-6 P1-01).

`query` is at most `QUERY_MAX_LENGTH` (1000) code points. A longer one is a
400 `INVALID_REQUEST` from the request schema, before the handler runs, so
nothing is stored, embedded, searched or reranked — and the rule is the same in
every retrieval mode. The limit is an API contract, not a model's token budget:
the BGE pair budget is the reranker adapter's own check
(`test_reranker_adapter.py`).

Embedding, LLM and reranker are stand-ins; parser and stores are production
code over a plain-text stand-in parser, as in `test_hybrid_bm25_publication.py`.
"""

from __future__ import annotations

from collections.abc import Sequence

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from dask.api.app import create_app
from dask.api.errors import ErrorCode
from dask.api.v1.router import OWNER_ID_HEADER
from dask.api.v1.schemas import QUERY_MAX_LENGTH, ChatRequest
from dask.composition_root import Settings
from dask.composition_root.bootstrap import bootstrap_index
from dask.composition_root.wiring import (
    build_chat_use_case,
    build_conversation_service,
    build_document_registry,
    build_stack,
)
from dask.infrastructure.search.hybrid_read import PublicationHybridReader
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from tests_app.test_document_api import ScriptedLLM
from tests_app.test_hybrid_bm25_publication import CORPUS, CountingEmbedding, PlainTextParser
from tests_app.turns import new_turn_id

MODES = ("DENSE", "HYBRID", "HYBRID_RERANK")
OWNER = "owner_query_limit"


# ------------------------------------------------------------------ schema


def request(query: str) -> ChatRequest:
    return ChatRequest(conversation_id="conv", turn_id="turn", query=query)


def test_the_limit_is_1000() -> None:
    assert QUERY_MAX_LENGTH == 1000


@pytest.mark.parametrize("unit", ["가", "a", "😀"])
def test_the_limit_counts_code_points(unit: str) -> None:
    # 1000 emoji are 2000 UTF-16 units and 4000 UTF-8 bytes, and still fit:
    # the unit is code points, like `turn_id` and `EXCERPT_MAX`.
    assert request(unit * QUERY_MAX_LENGTH).query == unit * QUERY_MAX_LENGTH
    with pytest.raises(ValidationError):
        request(unit * (QUERY_MAX_LENGTH + 1))


@pytest.mark.parametrize("query", ["", "   ", "\n\t"])
def test_a_blank_query_is_still_refused(query: str) -> None:
    with pytest.raises(ValidationError):
        request(query)


# ---------------------------------------------------------------- over HTTP


class Spy:
    embed_queries = 0
    dense_searches = 0
    hybrid_reads = 0
    reranks = 0


class SpyEmbedding(CountingEmbedding):
    def embed_query(self, text: str):
        Spy.embed_queries += 1
        return super().embed_query(text)


class SpyReranker:
    def score(self, query: str, passages: Sequence[str]):
        Spy.reranks += 1
        return [0.0] * len(passages)


@pytest.fixture
def spies(monkeypatch):
    for name in ("embed_queries", "dense_searches", "hybrid_reads", "reranks"):
        setattr(Spy, name, 0)
    search, read = InMemoryExactSearchIndex.search, PublicationHybridReader.read

    def counted_search(self, *args, **kwargs):
        Spy.dense_searches += 1
        return search(self, *args, **kwargs)

    def counted_read(self, *args, **kwargs):
        Spy.hybrid_reads += 1
        return read(self, *args, **kwargs)

    monkeypatch.setattr(InMemoryExactSearchIndex, "search", counted_search)
    monkeypatch.setattr(PublicationHybridReader, "read", counted_read)
    return Spy


def client_for(mode: str) -> TestClient:
    settings = Settings(retrieval_mode=mode, log_level="WARNING", environment="test")
    stack = build_stack(
        settings,
        embedding=SpyEmbedding(),
        llm=ScriptedLLM(),
        reranker=SpyReranker() if mode == "HYBRID_RERANK" else None,
    )
    bootstrap_index(
        parser=PlainTextParser(),
        embedding=stack.embedding,
        search_index=stack.search_index,
        sparse_index=stack.sparse_index,
        documents=CORPUS,
        registry=build_document_registry(stack.search_index),
    )
    conversations = build_conversation_service()
    app = create_app(
        settings,
        conversations=conversations,
        chat=build_chat_use_case(conversations, stack.pipeline, settings=settings),
    )
    return TestClient(app, raise_server_exceptions=False)


def chat(client: TestClient, query: str):
    headers = {OWNER_ID_HEADER: OWNER}
    conversation = client.post("/api/v1/conversations", headers=headers).json()["conversation_id"]
    response = client.post(
        "/api/v1/chat",
        headers=headers,
        json={"conversation_id": conversation, "turn_id": new_turn_id(), "query": query},
    )
    messages = client.get(f"/api/v1/conversations/{conversation}/messages", headers=headers)
    return response, messages.json()["messages"]


def longest(units: int) -> str:
    # Ends in a word the corpus contains, so both legs have something to return.
    tail = " 기숙사 귀사"
    return "가" * (units - len(tail)) + tail


@pytest.mark.parametrize("mode", MODES)
def test_a_query_at_the_limit_is_answered_in_every_mode(spies, mode: str) -> None:
    response, messages = chat(client_for(mode), longest(QUERY_MAX_LENGTH))
    assert response.status_code == 200, response.text
    assert spies.embed_queries == 1
    assert spies.dense_searches + spies.hybrid_reads == 1
    assert spies.reranks == (1 if mode == "HYBRID_RERANK" else 0)
    assert [m["role"] for m in messages] == ["USER", "ASSISTANT"]


@pytest.mark.parametrize("mode", MODES)
def test_a_query_over_the_limit_is_400_before_anything_runs_in_every_mode(
    spies, mode: str
) -> None:
    response, messages = chat(client_for(mode), longest(QUERY_MAX_LENGTH + 1))
    assert response.status_code == 400
    assert response.json()["error"]["code"] == ErrorCode.INVALID_REQUEST
    # Refused by the schema: no stored message, no embedding, no search, no rerank.
    assert messages == []
    assert (spies.embed_queries, spies.dense_searches, spies.hybrid_reads, spies.reranks) == (
        0,
        0,
        0,
        0,
    )
