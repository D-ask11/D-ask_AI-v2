"""Domain invariants taken from System-Architecture §10/§11/§21–§30."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from tests_app.turns import turns_for
from dask.ai.evidence import EvidenceDecision, EvidenceStatus
from dask.ai.execution import AIExecutionResult
from dask.ai.generation.response import Citation, ResponseResult, ResponseType
from dask.ai.input import AIInput, ConversationContext, Turn, TurnRole
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef
from dask.ai.retrieval.result import RetrievalResult, RetrievalTrace
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultType,
)


# The smallest valid stored result. These tests are about ordering, linking and
# ownership, not about what an answer returned.
RESULT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)


class _Location(SourceLocation):
    """Test-only stand-in: §24 leaves the concrete structure open."""

    __slots__ = ()


def _evidence(evidence_id: str = "evidence_A_01") -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id=evidence_id,
        document_id="academic-calendar-2026-0618",
        chunk_id="c0-abc",
        content="여름방학은 2026-07-24부터 시작한다.",
        source=SourceRef(
            source_type="PDF",
            title="2026학년도 연간 학사일정 안내",
            source_name="2026학년도 연간 학사일정",
        ),
        source_location=_Location(),
        retrieval_score=0.91,
    )


def _retrieval(*evidence: RetrievedEvidence, top_k: int = 5) -> RetrievalResult:
    return RetrievalResult(
        evidence=evidence,
        trace=RetrievalTrace(
            strategy="dense", requested_top_k=top_k, returned_count=len(evidence)
        ),
    )


# --- §10 QueryContext -------------------------------------------------------


def test_first_question_retrieves_with_the_original_query() -> None:
    # §34 Case A
    context = QueryContext(
        original_query="생활관 귀사 시간 알려줘",
        context_usage=ContextUsage(False, False, ContextUsageReason.NO_CONTEXT),
    )
    assert context.contextualized_query is None
    assert context.effective_retrieval_query == "생활관 귀사 시간 알려줘"


def test_follow_up_retrieves_with_the_contextualized_query() -> None:
    # §34 Case B
    context = QueryContext(
        original_query="그럼 주말에는?",
        context_usage=ContextUsage(True, True, ContextUsageReason.CONTEXT_USED),
        contextualized_query="생활관 주말 귀사 시간",
    )
    assert context.original_query == "그럼 주말에는?"  # Invariant 9: never overwritten
    assert context.effective_retrieval_query == "생활관 주말 귀사 시간"


def test_topic_change_keeps_the_original_query() -> None:
    # §34 Case C
    context = QueryContext(
        original_query="오늘 급식 메뉴 뭐야?",
        context_usage=ContextUsage(True, False, ContextUsageReason.IRRELEVANT_CONTEXT),
    )
    assert context.effective_retrieval_query == "오늘 급식 메뉴 뭐야?"


def test_context_usage_reason_must_match_its_flags() -> None:
    with pytest.raises(ValueError):
        ContextUsage(True, True, ContextUsageReason.NO_CONTEXT)


def test_semantic_use_requires_structural_presence() -> None:
    with pytest.raises(ValueError):
        ContextUsage(False, True, ContextUsageReason.CONTEXT_USED)


def test_contextualized_query_requires_semantic_use() -> None:
    with pytest.raises(ValueError):
        QueryContext(
            original_query="그럼 주말에는?",
            context_usage=ContextUsage(True, False, ContextUsageReason.IRRELEVANT_CONTEXT),
            contextualized_query="생활관 주말 귀사 시간",
        )


# --- §7 / §8 AI input -------------------------------------------------------


def test_ai_input_defaults_to_an_empty_context() -> None:
    assert AIInput(original_query="질문").conversation_context.is_empty


def test_conversation_context_keeps_turns_and_summary_apart() -> None:
    context = ConversationContext(
        recent_turns=(Turn(TurnRole.USER, "생활관 귀사 시간"),), summary="생활관 관련 대화"
    )
    assert context.recent_turns[0].role is TurnRole.USER
    assert context.summary == "생활관 관련 대화"


# --- §22 / §23 retrieval ----------------------------------------------------


def test_retrieval_trace_count_must_match_the_evidence() -> None:
    with pytest.raises(ValueError):
        RetrievalResult(
            evidence=(_evidence(),),
            trace=RetrievalTrace(strategy="dense", requested_top_k=5, returned_count=2),
        )


def test_retrieval_must_not_exceed_requested_top_k() -> None:
    with pytest.raises(ValueError):
        _retrieval(_evidence("a"), _evidence("b"), top_k=1)


def test_evidence_id_is_unique_within_one_execution() -> None:
    with pytest.raises(ValueError):
        _retrieval(_evidence("same"), _evidence("same"))


def test_empty_retrieval_is_an_explicit_state() -> None:
    assert _retrieval().is_empty


# --- §28 / §30 decision and response ---------------------------------------


def test_confidence_stays_within_range() -> None:
    assert EvidenceDecision(EvidenceStatus.SUFFICIENT, confidence=0.5).confidence == 0.5
    with pytest.raises(ValueError):
        EvidenceDecision(EvidenceStatus.SUFFICIENT, confidence=1.5)


def test_insufficient_evidence_response_carries_no_citation() -> None:
    with pytest.raises(ValueError):
        ResponseResult(
            response_type=ResponseType.INSUFFICIENT_EVIDENCE,
            content="확인할 수 있는 근거가 부족합니다.",
            citations=(Citation("evidence_A_01"),),
        )


def test_grounded_answer_carries_at_least_one_citation() -> None:
    with pytest.raises(ValueError, match="at least one citation"):
        ResponseResult(
            response_type=ResponseType.GROUNDED_ANSWER,
            content="답변",
        )


def test_internal_citation_holds_only_an_evidence_id() -> None:
    # §25: display fields belong to the API/observability view, not here.
    assert {field for field in Citation.__dataclass_fields__} == {"evidence_id"}


# --- §21 AIExecutionResult --------------------------------------------------


def _execution(status: EvidenceStatus, response: ResponseResult) -> AIExecutionResult:
    return AIExecutionResult(
        query_context=QueryContext(
            original_query="여름방학 언제 시작해?",
            context_usage=ContextUsage(False, False, ContextUsageReason.NO_CONTEXT),
        ),
        retrieval=_retrieval(_evidence()),
        evidence_decision=EvidenceDecision(status),
        response=response,
    )


def test_sufficient_pairs_with_grounded_answer() -> None:
    result = _execution(
        EvidenceStatus.SUFFICIENT,
        ResponseResult(
            ResponseType.GROUNDED_ANSWER, "2026-07-24부터입니다.", (Citation("evidence_A_01"),)
        ),
    )
    assert result.response.response_type is ResponseType.GROUNDED_ANSWER


def test_insufficient_pairs_with_insufficient_evidence() -> None:
    result = _execution(
        EvidenceStatus.INSUFFICIENT,
        ResponseResult(ResponseType.INSUFFICIENT_EVIDENCE, "근거가 부족합니다."),
    )
    assert result.response.citations == ()


def test_mismatched_status_and_response_type_is_rejected() -> None:
    with pytest.raises(ValueError):
        _execution(
            EvidenceStatus.INSUFFICIENT,
            ResponseResult(ResponseType.GROUNDED_ANSWER, "2026-07-24부터입니다."),
        )


def test_citation_must_reference_evidence_of_this_execution() -> None:
    with pytest.raises(ValueError):
        _execution(
            EvidenceStatus.SUFFICIENT,
            ResponseResult(
                ResponseType.GROUNDED_ANSWER, "답변", (Citation("evidence_from_elsewhere"),)
            ),
        )


# --- §6 conversation --------------------------------------------------------


def test_conversation_ownership_is_a_plain_comparison() -> None:
    conversation = Conversation("c-1", "owner-1", datetime(2026, 9, 17, tzinfo=UTC))
    assert conversation.owned_by("owner-1")
    assert not conversation.owned_by("owner-2")


def test_messages_must_carry_store_sequence_in_order() -> None:
    # §6 order is store order: positions 1..n, in tuple order.
    question = Message(
        "m-1", MessageRole.USER, "질문", datetime(2026, 9, 17, 9, tzinfo=UTC), sequence=1
    )
    answer = Message(
        "m-2",
        MessageRole.ASSISTANT,
        "답변",
        datetime(2026, 9, 17, 10, tzinfo=UTC),
        reply_to="m-1",
        sequence=2,
        result=RESULT,
    )
    created = datetime(2026, 9, 17, tzinfo=UTC)
    Conversation("c-1", "owner-1", created, (question, answer), turns_for((question, answer)))
    for messages in (
        (question, replace(answer, sequence=3)),  # a gap
        (replace(question, sequence=2), replace(answer, sequence=1)),  # reversed
        (replace(question, sequence=None), answer),  # never stored
    ):
        with pytest.raises(ValueError):
            Conversation("c-1", "owner-1", created, messages, turns_for(messages))


def test_wall_clock_order_is_not_the_ordering_invariant() -> None:
    # A timestamp is read before the atomic append, so a message stamped later
    # can legitimately be stored first. That is not corruption.
    stamped_later = Message(
        "m-1", MessageRole.USER, "먼저 저장", datetime(2026, 9, 17, 10, tzinfo=UTC), sequence=1
    )
    stamped_earlier = Message(
        "m-2", MessageRole.USER, "나중 저장", datetime(2026, 9, 17, 9, tzinfo=UTC), sequence=2
    )
    messages = (stamped_later, stamped_earlier)
    conversation = Conversation(
        "c-1", "owner-1", datetime(2026, 9, 17, tzinfo=UTC), messages, turns_for(messages)
    )
    assert [m.message_id for m in conversation.messages] == ["m-1", "m-2"]
