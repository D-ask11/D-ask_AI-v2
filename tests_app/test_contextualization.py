"""Context Interpretation — §9, §10, §11, Invariant 8.

The §11 observability distinction is the subject: "context structurally
existed" and "context was semantically used" are different facts, and Phase 1
reports the second as false because no query rewriting exists.
"""

from __future__ import annotations

from dask.ai.input import AIInput, ConversationContext, Turn, TurnRole
from dask.ai.query import ContextUsageReason
from dask.ai.retrieval.contextualization import contextualize


def test_no_context_is_case_a() -> None:
    query_context = contextualize(AIInput(original_query="귀사 시간이 언제야?"))
    assert query_context.context_usage.reason is ContextUsageReason.NO_CONTEXT
    assert query_context.context_usage.structural_context_present is False
    assert query_context.context_usage.semantic_context_used is False


def test_present_but_unused_context_is_case_b() -> None:
    # Not dead code kept for symmetry: when Context Selection starts passing
    # turns, the correct §11 label must already be the one this produces.
    query_context = contextualize(
        AIInput(
            original_query="주말에도 똑같아?",
            conversation_context=ConversationContext(
                recent_turns=(Turn(TurnRole.USER, "귀사 시간이 언제야?"),)
            ),
        )
    )
    assert query_context.context_usage.reason is ContextUsageReason.IRRELEVANT_CONTEXT
    assert query_context.context_usage.structural_context_present is True
    assert query_context.context_usage.semantic_context_used is False


def test_a_summary_alone_counts_as_structural_context() -> None:
    query_context = contextualize(
        AIInput(
            original_query="그럼 주말은?",
            conversation_context=ConversationContext(summary="생활관 귀사 시간 대화"),
        )
    )
    assert query_context.context_usage.structural_context_present is True


def test_the_original_query_is_never_overwritten() -> None:
    # §10 Invariant / Invariant 9.
    query_context = contextualize(
        AIInput(
            original_query="주말에도 똑같아?",
            conversation_context=ConversationContext(summary="이전 대화"),
        )
    )
    assert query_context.original_query == "주말에도 똑같아?"
    assert query_context.contextualized_query is None
    assert query_context.effective_retrieval_query == "주말에도 똑같아?"


def test_phase_1_never_rewrites_the_query() -> None:
    # F-003's Context Management strategy is an Open Decision and query
    # rewriting is Phase 2; reporting CONTEXT_USED would claim a capability
    # that has not been built.
    for ai_input in (
        AIInput(original_query="질문"),
        AIInput(
            original_query="질문",
            conversation_context=ConversationContext(summary="요약"),
        ),
    ):
        assert (
            contextualize(ai_input).context_usage.reason
            is not ContextUsageReason.CONTEXT_USED
        )
