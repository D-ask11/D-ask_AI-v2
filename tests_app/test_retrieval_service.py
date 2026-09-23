"""Query retrieval orchestration — §22, F-006.

    QueryContext → query embedding → SearchPort → RetrievalResult

Also pins the two F-006 boundaries that M2-4 depends on: an empty retrieval is
a normal result, and a system failure is never turned into one.
"""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.service import DENSE_STRATEGY, RetrievalService
from dask.errors import FailedComponent, RequestError, SystemFailure

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
CONTEXT_USED = ContextUsage(True, True, ContextUsageReason.CONTEXT_USED)


def evidence(index: int) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"c0-{index}",
        content=f"content {index}",
        source=SourceRef(
            source_type="PDF", title=f"문서 {index}", source_name=f"doc-{index}.pdf"
        ),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
        retrieval_score=1.0 / index,
    )


class FakeEmbedding:
    def __init__(self, error: Exception | None = None):
        self.queries: list[str] = []
        self._error = error

    def embed_documents(self, texts: Sequence[str]):
        raise AssertionError("retrieval must not use the document path")

    def embed_query(self, text: str):
        if self._error is not None:
            raise self._error
        self.queries.append(text)
        return [1.0, 0.0]


class FakeSearch:
    def __init__(self, results: list[RetrievedEvidence] | None = None,
                 error: Exception | None = None):
        self._results = results if results is not None else [evidence(1), evidence(2)]
        self._error = error
        self.calls: list[tuple] = []

    def search(self, query_vector, *, top_k: int):
        if self._error is not None:
            raise self._error
        self.calls.append((tuple(query_vector), top_k))
        return self._results[:top_k]


def service(embedding=None, search=None, default_top_k: int = 5):
    embedding = embedding or FakeEmbedding()
    search = search or FakeSearch()
    return RetrievalService(embedding, search, default_top_k=default_top_k), embedding, search


def test_the_query_is_embedded_and_passed_to_the_search_port() -> None:
    retrieval, embedding, search = service()
    result = retrieval.retrieve(QueryContext("언제 개학하나요?", NO_CONTEXT))
    assert embedding.queries == ["언제 개학하나요?"]
    assert search.calls == [((1.0, 0.0), 5)]
    assert result.trace.strategy == DENSE_STRATEGY
    assert result.trace.requested_top_k == 5
    assert result.trace.returned_count == len(result.evidence) == 2


def test_the_effective_retrieval_query_is_used_not_the_original() -> None:
    # §10: effective_retrieval_query = contextualized_query ?? original_query.
    # M2-3 never produces a contextualized query, but the call site reads the
    # derived property so Phase 2 rewriting needs no change here.
    retrieval, embedding, _ = service()
    retrieval.retrieve(
        QueryContext("그럼 그때는요?", CONTEXT_USED, contextualized_query="2026년 개학일은 언제인가요?")
    )
    assert embedding.queries == ["2026년 개학일은 언제인가요?"]


def test_top_k_defaults_to_the_configured_value_and_is_overridable() -> None:
    retrieval, _, search = service(default_top_k=3)
    assert retrieval.default_top_k == 3
    retrieval.retrieve(QueryContext("q", NO_CONTEXT))
    retrieval.retrieve(QueryContext("q", NO_CONTEXT), top_k=1)
    assert [top_k for _, top_k in search.calls] == [3, 1]


def test_the_result_never_exceeds_the_requested_top_k() -> None:
    retrieval, _, _ = service(search=FakeSearch([evidence(i) for i in range(1, 6)]))
    result = retrieval.retrieve(QueryContext("q", NO_CONTEXT), top_k=2)
    assert len(result.evidence) == 2
    assert result.trace.requested_top_k == 2


def test_an_empty_retrieval_is_a_normal_result() -> None:
    retrieval, _, _ = service(search=FakeSearch([]))
    result = retrieval.retrieve(QueryContext("근거가 없는 질문", NO_CONTEXT))
    assert result.is_empty
    assert result.evidence == ()
    assert result.trace.returned_count == 0
    # F-009 Evidence Sufficiency is M2-4. An empty retrieval is deliberately
    # NOT judged here, and nothing in this slice derives INSUFFICIENT from it.


def test_a_search_failure_is_not_degraded_into_an_empty_result() -> None:
    failure = SystemFailure(FailedComponent.SEARCH_STORE, "store unavailable")
    retrieval, _, _ = service(search=FakeSearch(error=failure))
    with pytest.raises(SystemFailure) as caught:
        retrieval.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_an_embedding_failure_propagates() -> None:
    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "model unavailable")
    retrieval, _, search = service(embedding=FakeEmbedding(error=failure))
    with pytest.raises(SystemFailure) as caught:
        retrieval.retrieve(QueryContext("q", NO_CONTEXT))
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert search.calls == []


def test_an_invalid_top_k_is_refused_as_a_request_error() -> None:
    # NFR-S01: refused at the boundary, before anything is embedded or
    # searched, and classified as a request error rather than a System Failure.
    retrieval, embedding, search = service()
    # `True` is an int in Python; accepting it would silently mean top_k=1.
    for bad in (0, -1, True, 1.5, "3", None.__class__):
        with pytest.raises(RequestError, match="positive integer"):
            retrieval.retrieve(QueryContext("q", NO_CONTEXT), top_k=bad)
    assert embedding.queries == []
    assert search.calls == []


def test_a_non_positive_default_top_k_is_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="positive integer"):
        RetrievalService(FakeEmbedding(), FakeSearch(), default_top_k=0)
