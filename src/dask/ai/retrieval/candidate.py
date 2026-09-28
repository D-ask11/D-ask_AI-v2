"""RetrievalCandidate — the pre-evidence form of a retrieved chunk (Phase 2 contract).

`RetrievedEvidence` is the *final* form: its `evidence_id` is execution-scoped
(§23) and the S0-compatible adapter mints it from its own rank. That is right
for a single retriever and wrong for more than one — a dense and a sparse leg
would both hand out `ev-001` — so each leg returns this type instead (one per
document: the document's representative passage in that leg), and an
`evidence_id` is assigned once, from the final order.

It carries exactly the §23/§24 traceability `RetrievedEvidence` carries, so a
candidate can always become evidence without re-reading anything. `score` is
the score of whichever stage produced this candidate (dense cosine, sparse
relevance, fused, reranked); scores from different stages are not comparable
and nothing compares them.
"""

from __future__ import annotations

from dataclasses import dataclass

from dask.ai.retrieval.evidence import RetrievedEvidence, SourceLocation, SourceRef

__all__ = ["RetrievalCandidate"]


@dataclass(frozen=True, slots=True)
class RetrievalCandidate:
    document_id: str
    chunk_id: str
    content: str
    source: SourceRef
    source_location: SourceLocation
    score: float | None = None

    def __post_init__(self) -> None:
        for name in ("document_id", "chunk_id", "content"):
            if not getattr(self, name).strip():
                raise ValueError(f"{name} must be non-empty")

    @classmethod
    def from_evidence(cls, evidence: RetrievedEvidence) -> RetrievalCandidate:
        """Drop the execution-scoped id; keep traceability and the score."""
        return cls(
            document_id=evidence.document_id,
            chunk_id=evidence.chunk_id,
            content=evidence.content,
            source=evidence.source,
            source_location=evidence.source_location,
            score=evidence.retrieval_score,
        )

    def to_evidence(self, evidence_id: str, *, score: float | None = None) -> RetrievedEvidence:
        """Final evidence for this passage.

        `score`, when given, is the score of the stage that ordered it (fused
        or reranked) and replaces this passage's leg score.
        """
        return RetrievedEvidence(
            evidence_id=evidence_id,
            document_id=self.document_id,
            chunk_id=self.chunk_id,
            content=self.content,
            source=self.source,
            source_location=self.source_location,
            retrieval_score=self.score if score is None else score,
        )

    def same_chunk(self, other: RetrievalCandidate) -> bool:
        """Whether both describe one chunk with identical traceability.

        `score` is excluded: a later stage re-scores a candidate, it never
        changes what the candidate points at.
        """
        return (
            self.document_id == other.document_id
            and self.chunk_id == other.chunk_id
            and self.content == other.content
            and self.source == other.source
            and self.source_location == other.source_location
        )
