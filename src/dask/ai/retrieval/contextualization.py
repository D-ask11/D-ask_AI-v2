"""Context Interpretation — §9, §10, §11, Invariant 8.

    AIInput → QueryContext

§9 splits two responsibilities that are easy to merge by accident:

    Context Selection      어떤 대화 정보를 AI에게 넘길 것인가?   Conversation/Application
    Context Interpretation 받은 Context를 Retrieval에 어떻게 쓸까?  AI Retrieval

This module is the second one, and it lives in `ai/retrieval` because §9 says
query contextualization changes for retrieval-quality reasons. Invariant 8 adds
that it is an internal AI stage, not a separate service — so Application hands
over an `AIInput` and never builds a `QueryContext` itself. If it did, the
decision about how context affects retrieval would migrate out of `dask.ai`
one call site at a time.

## Phase 1 does no query rewriting

`contextualized_query` is always `None` here, so §10's derivation

    effective_retrieval_query = contextualized_query ?? original_query

always yields the original query. That is not a simplification of a decided
design; it is the absence of a decision. F-003 lists the Context Management
strategy — full history / recent N turns / token budget / summary — as an Open
Decision, and PRD/§39 place query rewriting in Phase 2. Writing a rewriter here
would pick an F-003 strategy by implementing one.

## Why the three §11 cases are all reachable

§11 separates "context structurally existed" from "context was semantically
used" precisely so that a future rewriter can be evaluated against the current
behaviour. Both branches below are therefore honest today:

    context 없음        → NO_CONTEXT          (Case A)
    context 있고 미사용 → IRRELEVANT_CONTEXT  (Case B)

Case C (`CONTEXT_USED`) cannot occur while no rewriting happens, and
`QueryContext` enforces that: a `contextualized_query` exists **iff**
`semantic_context_used` is true. A future rewriter changes this function, not
that invariant.

In the M2-5 service path Application supplies an empty `ConversationContext`
(F-003 undecided), so only Case A is reached in practice. Case B is kept and
tested rather than deleted — the day Context Selection starts passing turns,
the correct observability label must already be the one this function produces,
not one added in the same change that starts using context.
"""

from __future__ import annotations

from dask.ai.input import AIInput
from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext

__all__ = ["contextualize"]


def contextualize(ai_input: AIInput) -> QueryContext:
    """Turn what Application selected into the query context retrieval uses."""
    structural_context_present = not ai_input.conversation_context.is_empty
    return QueryContext(
        original_query=ai_input.original_query,
        context_usage=ContextUsage(
            structural_context_present=structural_context_present,
            # No rewriting exists, so context is never *used* — saying otherwise
            # would report a Phase 2 capability that has not been built.
            semantic_context_used=False,
            reason=(
                ContextUsageReason.IRRELEVANT_CONTEXT
                if structural_context_present
                else ContextUsageReason.NO_CONTEXT
            ),
        ),
        # §10 Invariant: the original query is never overwritten. It is not
        # merely left alone here — there is nothing that could overwrite it.
        contextualized_query=None,
    )
