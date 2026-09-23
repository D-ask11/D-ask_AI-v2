"""Generation service and internal citation — §25, §29, §30, F-007..F-009.

The two response paths and the citation invariant, exercised with a deterministic
fake provider. The real provider is covered by `test_llm_adapter.py` (mapping)
and the optional real-provider smoke in `test_generation_smoke.py`.
"""

from __future__ import annotations

import pytest

from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.execution import AIExecutionResult
from dask.ai.generation.prompt import PROMPT_VERSION
from dask.ai.generation.response import Citation, ResponseResult, ResponseType
from dask.ai.generation.service import INSUFFICIENT_EVIDENCE_MESSAGE, GenerationService
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.ai.sufficiency import RetrievalPresencePolicy
from dask.errors import FailedComponent, SystemFailure

NO_CONTEXT = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
QUERY = QueryContext("개학일이 언제인가요?", NO_CONTEXT)

SUFFICIENT = EvidenceDecision(EvidenceStatus.SUFFICIENT, reason="EVIDENCE_PRESENT")
INSUFFICIENT = EvidenceDecision(EvidenceStatus.INSUFFICIENT, reason="EMPTY_RETRIEVAL")


class FakeLLM:
    """Records calls and returns a scripted completion."""

    def __init__(self, completion: str = '{"answer": "3월 2일입니다.", "evidence_ids": ["ev-001"]}',
                 error: Exception | None = None):
        self.prompts: list[str] = []
        self._completion = completion
        self._error = error

    def generate(self, prompt: str) -> str:
        self.prompts.append(prompt)
        if self._error is not None:
            raise self._error
        return self._completion


def pdf_evidence(index: int = 1) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=f"ev-{index:03d}",
        document_id=f"academic-calendar-{index}",
        chunk_id=f"c0-{index}",
        content=f"2026학년도 개학 관련 내용 {index}",
        source=SourceRef(
            source_type="PDF",
            title=f"학사일정 {index}",
            source_name=f"calendar-{index}.pdf",
        ),
        source_location=PageLocation(page=index, span=CharSpan(0, 20)),
        retrieval_score=1.0 / index,
    )


def hwp_evidence() -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id="ev-009",
        document_id="afterschool-fee",
        chunk_id="c0-hwp",
        content="방과후 수강료 납부 기한",
        source=SourceRef(source_type="HWP", title="수강료 안내", source_name="fee.hwp"),
        source_location=SectionLocation(section=1, stream="BodyText/Section1", span=CharSpan(0, 10)),
    )


def retrieval(*items: RetrievedEvidence) -> RetrievalResult:
    return RetrievalResult(
        evidence=items,
        trace=RetrievalTrace(strategy="DENSE", requested_top_k=5, returned_count=len(items)),
    )


# --------------------------------------------------------------- SUFFICIENT


def test_sufficient_evidence_calls_the_provider_and_produces_a_grounded_answer() -> None:
    llm = FakeLLM()
    response = GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert len(llm.prompts) == 1
    assert response.response_type is ResponseType.GROUNDED_ANSWER
    assert response.content == "3월 2일입니다."
    assert response.citations == (Citation(evidence_id="ev-001"),)


def test_the_prompt_sent_is_the_grounded_prompt() -> None:
    llm = FakeLLM()
    GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    prompt = llm.prompts[0]
    assert "개학일이 언제인가요?" in prompt
    assert "ev-001" in prompt
    assert "2026학년도 개학 관련 내용 1" in prompt


def test_the_generation_record_names_the_prompt_version() -> None:
    llm = FakeLLM()
    response = GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert response.generation_metadata is not None
    assert response.generation_metadata["prompt_version"] == PROMPT_VERSION
    assert response.generation_metadata["evidence_offered"] == 1
    assert response.generation_metadata["evidence_cited"] == 1


# ------------------------------------------------------------- INSUFFICIENT


def test_insufficient_evidence_never_calls_the_provider() -> None:
    # F-007 rule 4 / F-009 AC: the grounded generation path is not executed.
    llm = FakeLLM()
    response = GenerationService(llm).generate(QUERY, retrieval(), INSUFFICIENT)
    assert llm.prompts == []
    assert response.response_type is ResponseType.INSUFFICIENT_EVIDENCE


def test_insufficient_evidence_returns_a_limited_message_without_citations() -> None:
    response = GenerationService(FakeLLM()).generate(QUERY, retrieval(), INSUFFICIENT)
    assert response.content == INSUFFICIENT_EVIDENCE_MESSAGE
    assert response.citations == ()


def test_a_broken_provider_cannot_affect_the_insufficient_path() -> None:
    llm = FakeLLM(error=RuntimeError("provider down"))
    response = GenerationService(llm).generate(QUERY, retrieval(), INSUFFICIENT)
    assert response.response_type is ResponseType.INSUFFICIENT_EVIDENCE
    assert llm.prompts == []


def test_an_insufficient_response_carrying_a_citation_is_impossible() -> None:
    # The type itself refuses it (NFR-AI03), independently of this service.
    with pytest.raises(ValueError, match="must not carry citations"):
        ResponseResult(
            response_type=ResponseType.INSUFFICIENT_EVIDENCE,
            content=INSUFFICIENT_EVIDENCE_MESSAGE,
            citations=(Citation(evidence_id="ev-001"),),
        )


# --------------------------------------------------------------- CITATION


def test_citations_reference_only_retrieved_evidence() -> None:
    llm = FakeLLM('{"answer": "답", "evidence_ids": ["ev-002", "ev-001"]}')
    response = GenerationService(llm).generate(
        QUERY, retrieval(pdf_evidence(1), pdf_evidence(2)), SUFFICIENT
    )
    assert [c.evidence_id for c in response.citations] == ["ev-001", "ev-002"]


def test_a_citation_outside_the_retrieval_is_rejected() -> None:
    llm = FakeLLM('{"answer": "답", "evidence_ids": ["ev-404"]}')
    with pytest.raises(SystemFailure) as caught:
        GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert caught.value.component is FailedComponent.LLM


def test_a_pdf_citation_traces_back_to_a_real_page() -> None:
    # F-008 / NFR-AI04: the citation resolves to Document, Chunk and location.
    evidence = pdf_evidence(3)
    llm = FakeLLM('{"answer": "답", "evidence_ids": ["ev-003"]}')
    result = retrieval(evidence)
    response = GenerationService(llm).generate(QUERY, result, SUFFICIENT)
    cited = {item.evidence_id: item for item in result.evidence}[
        response.citations[0].evidence_id
    ]
    assert isinstance(cited.source_location, PageLocation)
    assert cited.source_location.page == 3
    assert cited.document_id == "academic-calendar-3"
    assert cited.chunk_id == "c0-3"


def test_an_hwp_citation_traces_back_to_a_section_and_never_a_page() -> None:
    evidence = hwp_evidence()
    llm = FakeLLM('{"answer": "답", "evidence_ids": ["ev-009"]}')
    result = retrieval(evidence)
    response = GenerationService(llm).generate(QUERY, result, SUFFICIENT)
    cited = {item.evidence_id: item for item in result.evidence}[
        response.citations[0].evidence_id
    ]
    assert isinstance(cited.source_location, SectionLocation)
    assert cited.source_location.stream == "BodyText/Section1"
    assert not hasattr(cited.source_location, "page")


def test_a_grounded_answer_that_cites_nothing_is_refused() -> None:
    # §30 fixes GROUNDED_ANSWER at one or more citations. The separate generation
    # abstention representation remains undecided.
    llm = FakeLLM('{"answer": "제공된 문서에서 확인할 수 없습니다.", "evidence_ids": []}')
    with pytest.raises(SystemFailure, match="cites no evidence") as caught:
        GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert caught.value.component is FailedComponent.LLM


def test_the_sufficient_decision_is_not_rewritten_by_a_generation_failure() -> None:
    # §29 places the decision before generation, so a generation-path failure
    # cannot turn `SUFFICIENT` into `INSUFFICIENT`. The decision value the
    # sufficiency stage produced stays exactly what it produced.
    policy = RetrievalPresencePolicy()
    present = retrieval(pdf_evidence())
    decision = policy.decide(present)
    llm = FakeLLM('{"answer": "답", "evidence_ids": []}')
    with pytest.raises(SystemFailure):
        GenerationService(llm).generate(QUERY, present, decision)
    assert decision.status is EvidenceStatus.SUFFICIENT
    assert policy.decide(present) == decision


def test_the_citation_holds_only_an_evidence_id() -> None:
    # §25: display fields belong to the API view (§26), not to the domain type.
    llm = FakeLLM()
    response = GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert [field for field in Citation.__dataclass_fields__] == ["evidence_id"]
    assert response.citations[0].evidence_id == "ev-001"


# ---------------------------------------------------------- FAILURE BOUNDARY


def test_a_provider_failure_propagates_as_a_system_failure() -> None:
    llm = FakeLLM(error=SystemFailure(FailedComponent.LLM, "timeout"))
    with pytest.raises(SystemFailure) as caught:
        GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert caught.value.component is FailedComponent.LLM


def test_a_provider_failure_is_never_converted_into_a_domain_result() -> None:
    # §31 Architecture Rule: no `ResponseResult` and therefore no
    # `AIExecutionResult` exists for a failed execution.
    llm = FakeLLM(error=SystemFailure(FailedComponent.LLM, "provider unavailable"))
    with pytest.raises(SystemFailure):
        GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)


def test_malformed_provider_output_is_a_failure_not_an_answer() -> None:
    llm = FakeLLM("완전히 다른 텍스트")
    with pytest.raises(SystemFailure) as caught:
        GenerationService(llm).generate(QUERY, retrieval(pdf_evidence()), SUFFICIENT)
    assert caught.value.component is FailedComponent.LLM


# ------------------------------------------------------- pipeline consistency


def test_the_decision_and_the_response_type_stay_in_bijection() -> None:
    # §30, enforced by AIExecutionResult. Built here from the real service output
    # so that the service cannot drift from the invariant.
    service = GenerationService(FakeLLM())
    policy = RetrievalPresencePolicy()

    present = retrieval(pdf_evidence())
    decision = policy.decide(present)
    grounded = AIExecutionResult(
        query_context=QUERY,
        retrieval=present,
        evidence_decision=decision,
        response=service.generate(QUERY, present, decision),
    )
    assert grounded.response.response_type is ResponseType.GROUNDED_ANSWER

    empty = retrieval()
    empty_decision = policy.decide(empty)
    insufficient = AIExecutionResult(
        query_context=QUERY,
        retrieval=empty,
        evidence_decision=empty_decision,
        response=service.generate(QUERY, empty, empty_decision),
    )
    assert insufficient.response.response_type is ResponseType.INSUFFICIENT_EVIDENCE


def test_a_citation_from_another_execution_is_refused_at_the_result_boundary() -> None:
    # The service cannot produce this, so it is constructed directly: §25's
    # invariant must hold even if a future caller assembles a result by hand.
    with pytest.raises(ValueError, match="outside this execution"):
        AIExecutionResult(
            query_context=QUERY,
            retrieval=retrieval(pdf_evidence(1)),
            evidence_decision=SUFFICIENT,
            response=ResponseResult(
                response_type=ResponseType.GROUNDED_ANSWER,
                content="답",
                citations=(Citation(evidence_id="ev-002"),),
            ),
        )
