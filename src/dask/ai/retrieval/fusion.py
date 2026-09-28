"""FusionPolicy and the document candidate — Phase 2 contract (M4-1).

Fusion is a retrieval-quality decision (§14: AI owns logic that changes for AI
quality reasons), not a store capability, so it is a policy inside AI Retrieval
rather than a port with an infrastructure adapter — the same treatment
`EvidenceSufficiencyPolicy` gets. Keeping it here also keeps it out of
ADR-003: a store that fuses internally would make the search-store choice
decide ranking (ADR-003 D4 / T2).

## Ranking unit: the document

Every leg returns a **document ranking**, exactly as the Phase 1 dense control
does (m2-service-baseline §2.3): chunk scores are aggregated per document as
`max`, the chunk that produced the maximum represents the document (exact tie:
smallest `chunk_id`), and at most one candidate per `document_id` is returned.
A chunk-level leg would let one document occupy several ranks and win fusion
by volume, and moving dense to chunks instead would break the M1/M3
comparison. So A (dense), B (hybrid) and C (hybrid + rerank) all rank
documents.

## Fusion identity: `document_id`

A policy sees the leg rankings and returns only `(document_id, fused score)`.
It never returns passages, so it cannot invent or edit evidence. The service
then builds a `DocumentCandidate` that keeps **each leg's own contribution** —
its rank and its representative passage — because two legs may pick different
chunks for one document.

## Representative passage of a fused document

    the passage of the leg that ranked the document best (lowest rank)
    exact rank tie → smallest chunk_id (Unicode lexical)

Ranks, not scores: a dense cosine and a sparse relevance score are on
different scales, and comparing them would be meaningless.

The implemented policy is RRF (`dask.ai.retrieval.rrf`, M4-3). Its constant
and `candidate_depth` are provisional Phase 2 benchmark values, not contract.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from dask.ai.retrieval.candidate import RetrievalCandidate

__all__ = [
    "DocumentCandidate",
    "FusedDocument",
    "FusionPolicy",
    "LegContribution",
    "RankedCandidates",
]


@dataclass(frozen=True, slots=True)
class RankedCandidates:
    """One leg's document ranking: best first, one candidate per document."""

    retriever: str
    candidates: tuple[RetrievalCandidate, ...]

    def __post_init__(self) -> None:
        if not self.retriever.strip():
            raise ValueError("retriever must be non-empty")
        documents = [candidate.document_id for candidate in self.candidates]
        if len(set(documents)) != len(documents):
            raise ValueError(f"{self.retriever}: a document ranking lists each document once")

    def rank_of(self, document_id: str) -> int | None:
        """1-based rank of `document_id` in this leg, if the leg returned it."""
        for rank, candidate in enumerate(self.candidates, start=1):
            if candidate.document_id == document_id:
                return rank
        return None


@dataclass(frozen=True, slots=True)
class FusedDocument:
    """A fusion policy's output row: identity and fused score, nothing else."""

    document_id: str
    score: float


@runtime_checkable
class FusionPolicy(Protocol):
    def fuse(
        self, rankings: Sequence[RankedCandidates], *, limit: int
    ) -> Sequence[FusedDocument]:
        """At most `limit` documents drawn from `rankings`, best first.

        Deterministic, no duplicate `document_id`, finite scores; every
        document must appear in at least one ranking.
        """
        ...


@dataclass(frozen=True, slots=True)
class LegContribution:
    """What one leg said about a document: its rank and its passage."""

    retriever: str
    rank: int
    passage: RetrievalCandidate

    def __post_init__(self) -> None:
        if self.rank < 1:
            raise ValueError("rank is 1-based")


@dataclass(frozen=True, slots=True)
class DocumentCandidate:
    """A fused document with every leg's contribution kept apart."""

    document_id: str
    contributions: tuple[LegContribution, ...]
    score: float

    def __post_init__(self) -> None:
        if not self.contributions:
            raise ValueError("a fused document comes from at least one leg")
        if any(item.passage.document_id != self.document_id for item in self.contributions):
            raise ValueError("every contribution must belong to this document")
        retrievers = [item.retriever for item in self.contributions]
        if len(set(retrievers)) != len(retrievers):
            raise ValueError("one contribution per leg")

    @property
    def representative(self) -> RetrievalCandidate:
        """The best-ranked leg's passage; exact rank tie → smallest chunk_id."""
        best = min(self.contributions, key=lambda item: (item.rank, item.passage.chunk_id))
        return best.passage
