"""QueryContext and context-usage observability — §10 / §11.

§10 Invariant (also Architecture Invariant 9): `original_query` is never
overwritten by the contextualized query, and

    effective_retrieval_query = contextualized_query ?? original_query

§11 separates "context structurally existed" from "context was semantically
used", so that Phase 2 query rewriting can be evaluated on its own.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

__all__ = ["ContextUsage", "ContextUsageReason", "QueryContext"]


class ContextUsageReason(StrEnum):
    """The three cases §11 enumerates and §34 verifies as Case A / B / C."""

    NO_CONTEXT = "NO_CONTEXT"
    IRRELEVANT_CONTEXT = "IRRELEVANT_CONTEXT"
    CONTEXT_USED = "CONTEXT_USED"


# §11 states all three combinations explicitly; the reason is not free to
# disagree with the two booleans.
_REASON_BY_FLAGS = {
    (False, False): ContextUsageReason.NO_CONTEXT,
    (True, False): ContextUsageReason.IRRELEVANT_CONTEXT,
    (True, True): ContextUsageReason.CONTEXT_USED,
}


@dataclass(frozen=True, slots=True)
class ContextUsage:
    """Observable record of how conversation context was used (§11)."""

    structural_context_present: bool
    semantic_context_used: bool
    reason: ContextUsageReason

    def __post_init__(self) -> None:
        flags = (self.structural_context_present, self.semantic_context_used)
        expected = _REASON_BY_FLAGS.get(flags)
        if expected is None:
            # semantic use without structural presence is not one of the three
            # §11 cases.
            raise ValueError("semantic_context_used requires structural_context_present")
        if self.reason is not expected:
            raise ValueError(f"reason must be {expected} for {flags}")


@dataclass(frozen=True, slots=True)
class QueryContext:
    """§10. `effective_retrieval_query` is derived, never supplied."""

    original_query: str
    context_usage: ContextUsage
    contextualized_query: str | None = None

    def __post_init__(self) -> None:
        if not self.original_query.strip():
            raise ValueError("original_query must be non-empty")
        if self.contextualized_query is not None and not self.contextualized_query.strip():
            raise ValueError("contextualized_query must be null or non-empty")
        # §34: the contextualized query exists exactly in the CONTEXT_USED case.
        #   Case A  no context          (NO_CONTEXT)          → original query
        #   Case B  relevant context    (CONTEXT_USED)        → contextualized query
        #   Case C  irrelevant context  (IRRELEVANT_CONTEXT)  → original query
        used = self.context_usage.semantic_context_used
        if used != (self.contextualized_query is not None):
            raise ValueError(
                "contextualized_query must be present iff semantic_context_used is true"
            )

    @property
    def effective_retrieval_query(self) -> str:
        return self.contextualized_query or self.original_query
