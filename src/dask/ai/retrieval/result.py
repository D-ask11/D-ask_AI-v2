"""RetrievalResult and RetrievalTrace — §22.

§22 keeps the two apart: evidence is *what* was retrieved, the trace is *how*
the retrieval was performed.

The Phase 1 trace is deliberately minimal. §22 lists `strategy`,
`requested_top_k` and `returned_count` as the Phase 1 candidate set, and defers
`dense_score` / `sparse_score` / `fused_score` / `reranker_score` / `latency` to
Phase 2. Those Phase 2 fields are intentionally absent rather than reserved.

`strategy` stays a plain string: no retrieval-strategy taxonomy is defined in
any canonical document yet, and inventing one here would pre-empt Phase 2.
"""

from __future__ import annotations

from dataclasses import dataclass

from dask.ai.retrieval.evidence import RetrievedEvidence

__all__ = ["RetrievalResult", "RetrievalTrace"]


@dataclass(frozen=True, slots=True)
class RetrievalTrace:
    strategy: str
    requested_top_k: int
    returned_count: int

    def __post_init__(self) -> None:
        if not self.strategy.strip():
            raise ValueError("strategy must be non-empty")
        if self.requested_top_k < 1:
            raise ValueError("requested_top_k must be positive")
        if self.returned_count < 0:
            raise ValueError("returned_count must not be negative")


@dataclass(frozen=True, slots=True)
class RetrievalResult:
    evidence: tuple[RetrievedEvidence, ...]
    trace: RetrievalTrace

    def __post_init__(self) -> None:
        if self.trace.returned_count != len(self.evidence):
            raise ValueError("trace.returned_count must match the evidence count")
        ids = [item.evidence_id for item in self.evidence]
        if len(set(ids)) != len(ids):
            raise ValueError("evidence_id must be unique within one execution")
        # F-006 AC: the result count stays at or below the requested top_k.
        if len(self.evidence) > self.trace.requested_top_k:
            raise ValueError("returned more evidence than requested_top_k")

    @property
    def is_empty(self) -> bool:
        """F-006 requires an empty retrieval to be an explicit, distinct state.

        Whether an empty retrieval implies `INSUFFICIENT` is an F-009 Open
        Decision and is not derived here.
        """
        return not self.evidence
