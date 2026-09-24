"""AI execution pipeline — §21, §29, §30, §32, F-002.

    QueryContext → retrieval → sufficiency → generation → AIExecutionResult

These tests cover the composition: each stage's result is preserved, the stage
boundary is respected (no provider call on the insufficient path), and a failure
in any stage produces no `AIExecutionResult` at all (Invariant 20).

The §25 citation invariant and the §30 bijection are the *result type's* own
checks; they are exercised here through the pipeline rather than restated.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

import pytest

from dask.ai.evidence import EvidenceStatus
from dask.ai.generation.response import ResponseType
from dask.ai.generation.service import INSUFFICIENT_EVIDENCE_MESSAGE, GenerationService
from dask.ai.pipeline import AIPipeline
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.contextualization import QueryContextualizer
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.ai.retrieval.service import DENSE_STRATEGY, RetrievalService
from dask.ai.sufficiency import RetrievalPresencePolicy, SufficiencyReason
from dask.errors import FailedComponent, RequestError, SystemFailure

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
QUERY = QueryContext("개학일이 언제인가요?", NO_CONTEXT)
COMPLETION = '{"answer": "3월 2일입니다.", "evidence_ids": ["ev-001"]}'


def evidence(index: int) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"doc-{index}",
        chunk_id=f"c0-{index}",
        content=f"개학 관련 내용 {index}",
        source=SourceRef(
            source_type="PDF", title=f"문서 {index}", source_name=f"doc-{index}.pdf"
        ),
        source_location=PageLocation(page=1, span=CharSpan(0, 10)),
        retrieval_score=1.0 / index,
    )


class FakeEmbedding:
    def __init__(self, error: Exception | None = None):
        self._error = error

    def embed_documents(self, texts: Sequence[str]):
        raise AssertionError("generation must not embed documents")

    def embed_query(self, text: str):
        if self._error is not None:
            raise self._error
        return [1.0, 0.0]


class FakeSearch:
    def __init__(self, results=None, error: Exception | None = None):
        self._results = [evidence(1), evidence(2)] if results is None else results
        self._error = error

    def search(self, query_vector, *, top_k: int):
        if self._error is not None:
            raise self._error
        return self._results[:top_k]


class FakeLLM:
    def __init__(self, completion: str = COMPLETION, error: Exception | None = None):
        self.prompts: list[str] = []
        self._completion = completion
        self._error = error

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        if self._error is not None:
            raise self._error
        return self._completion


def pipeline(*, embedding=None, search=None, llm=None, top_k: int = 5):
    llm = llm or FakeLLM()
    built = AIPipeline(
        retrieval=RetrievalService(
            embedding or FakeEmbedding(), search or FakeSearch(), default_top_k=top_k
        ),
        sufficiency=RetrievalPresencePolicy(),
        generation=GenerationService(llm),
        contextualizer=QueryContextualizer(llm),
    )
    return built, llm


def test_a_sufficient_execution_reaches_a_grounded_answer_with_citations() -> None:
    built, llm = pipeline()
    result = built.execute(QUERY)
    assert result.retrieval.trace.strategy == DENSE_STRATEGY
    assert result.evidence_decision.status is EvidenceStatus.SUFFICIENT
    assert result.evidence_decision.reason == SufficiencyReason.EVIDENCE_PRESENT
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER
    assert [c.evidence_id for c in result.response.citations] == ["ev-001"]
    assert len(llm.prompts) == 1


def test_every_stage_result_is_preserved_for_failure_attribution() -> None:
    # §32 needs retrieval, the decision and the response side by side to tell a
    # retrieval failure from a decision failure from a generation failure.
    built, _ = pipeline()
    result = built.execute(QUERY)
    assert result.query_context is QUERY
    assert result.retrieval.trace.returned_count == 2
    assert result.evidence_decision.status is EvidenceStatus.SUFFICIENT
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER


def test_an_empty_retrieval_ends_in_the_insufficient_path_without_a_provider_call() -> None:
    built, llm = pipeline(search=FakeSearch(results=[]))
    result = built.execute(QUERY)
    assert result.evidence_decision.status is EvidenceStatus.INSUFFICIENT
    assert result.evidence_decision.reason == SufficiencyReason.EMPTY_RETRIEVAL
    assert result.response.response_type is ResponseType.INSUFFICIENT_EVIDENCE
    assert result.response.content == INSUFFICIENT_EVIDENCE_MESSAGE
    assert result.response.citations == ()
    assert llm.prompts == []


def test_the_citations_of_a_grounded_answer_are_evidence_of_this_execution() -> None:
    built, _ = pipeline()
    result = built.execute(QUERY)
    available = {item.evidence_id for item in result.retrieval.evidence}
    assert {c.evidence_id for c in result.response.citations} <= available


def test_a_search_failure_produces_no_execution_result() -> None:
    # Invariant 20 / §31: a failed execution must not yield an AIExecutionResult,
    # or a broken store would enter evaluation as a normal "no evidence" case.
    built, llm = pipeline(
        search=FakeSearch(error=SystemFailure(FailedComponent.SEARCH_STORE, "store down"))
    )
    with pytest.raises(SystemFailure) as caught:
        built.execute(QUERY)
    assert caught.value.component is FailedComponent.SEARCH_STORE
    assert llm.prompts == []


def test_an_embedding_failure_produces_no_execution_result() -> None:
    built, _ = pipeline(
        embedding=FakeEmbedding(
            error=SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "encoder down")
        )
    )
    with pytest.raises(SystemFailure) as caught:
        built.execute(QUERY)
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_generation_failure_produces_no_execution_result() -> None:
    built, _ = pipeline(llm=FakeLLM(error=SystemFailure(FailedComponent.LLM, "timeout")))
    with pytest.raises(SystemFailure) as caught:
        built.execute(QUERY)
    assert caught.value.component is FailedComponent.LLM


def test_a_hallucinated_citation_fails_the_execution() -> None:
    built, _ = pipeline(llm=FakeLLM('{"answer": "답", "evidence_ids": ["ev-999"]}'))
    with pytest.raises(SystemFailure, match="outside this execution"):
        built.execute(QUERY)


def test_a_rejected_request_never_reaches_the_provider() -> None:
    # NFR-S01: refused at the boundary, before embedding, search or generation.
    built, llm = pipeline()
    with pytest.raises(RequestError):
        built.execute(QUERY, top_k=0)
    assert llm.prompts == []


def test_top_k_is_passed_through_to_retrieval() -> None:
    built, _ = pipeline()
    result = built.execute(QUERY, top_k=1)
    assert result.retrieval.trace.requested_top_k == 1
    assert len(result.retrieval.evidence) == 1


def test_the_execution_is_deterministic_for_one_query() -> None:
    built, _ = pipeline()
    first = built.execute(QUERY)
    second = built.execute(QUERY)
    assert first.response.content == second.response.content
    assert first.response.citations == second.response.citations
    assert first.evidence_decision == second.evidence_decision


def sufficiency_records(caplog):
    return [
        record
        for record in caplog.records
        if getattr(record, "stage", None) == "EVIDENCE_SUFFICIENCY"
    ]


def test_the_decision_is_recorded_before_the_provider_is_called(caplog) -> None:
    # F-009 requires the decision to be observable for every evaluated question,
    # and §29 places the stage before generation.
    built, _ = pipeline()
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        built.execute(QUERY)
    records = sufficiency_records(caplog)
    assert len(records) == 1
    assert records[0].evidence_status == EvidenceStatus.SUFFICIENT.value
    assert records[0].evidence_reason == SufficiencyReason.EVIDENCE_PRESENT
    assert records[0].returned_count == 2


def test_a_generation_failure_does_not_erase_the_sufficient_observation(caplog) -> None:
    # No AIExecutionResult exists for a failed execution (Invariant 20), so the
    # decision would otherwise vanish with it — and §32 could no longer separate
    # an Evidence Decision Failure from a Generation Failure.
    built, _ = pipeline(llm=FakeLLM(error=SystemFailure(FailedComponent.LLM, "timeout")))
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        with pytest.raises(SystemFailure):
            built.execute(QUERY)
    records = sufficiency_records(caplog)
    assert len(records) == 1
    assert records[0].evidence_status == EvidenceStatus.SUFFICIENT.value


def test_an_answer_citing_no_evidence_fails_the_execution_without_rewriting_the_decision(
    caplog,
) -> None:
    built, _ = pipeline(llm=FakeLLM('{"answer": "확인할 수 없습니다.", "evidence_ids": []}'))
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        with pytest.raises(SystemFailure, match="cites no evidence") as caught:
            built.execute(QUERY)
    assert caught.value.component is FailedComponent.LLM
    # The SUFFICIENT judgement really happened and stays in the trace; what does
    # not exist is a ResponseResult claiming a basis it has none for.
    assert sufficiency_records(caplog)[0].evidence_status == EvidenceStatus.SUFFICIENT.value


def test_the_insufficient_decision_is_recorded_too(caplog) -> None:
    built, _ = pipeline(search=FakeSearch(results=[]))
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        built.execute(QUERY)
    record = sufficiency_records(caplog)[0]
    assert record.evidence_status == EvidenceStatus.INSUFFICIENT.value
    assert record.evidence_reason == SufficiencyReason.EMPTY_RETRIEVAL


def test_the_trace_record_carries_no_query_text_or_evidence_content(caplog) -> None:
    # NFR-S05: the stage record is an outcome, not a copy of the user's input or
    # of document content.
    built, _ = pipeline()
    with caplog.at_level(logging.INFO, logger="dask.ai.pipeline"):
        built.execute(QUERY)
    payload = " ".join(
        f"{key}={value}" for key, value in vars(sufficiency_records(caplog)[0]).items()
    )
    assert QUERY.original_query not in payload
    assert "개학 관련 내용" not in payload
