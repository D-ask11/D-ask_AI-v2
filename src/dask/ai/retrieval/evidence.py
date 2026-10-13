"""RetrievedEvidence and source traceability — §23 / §24.

§23 ID semantics:

    document_id    원본 Document의 영속 식별자
    chunk_id       Knowledge Base Chunk의 영속 식별자
    evidence_id    현재 AI Execution 안에서만 Evidence를 식별하는 ID

`evidence_id` is execution-scoped, not a persistent database id: the same chunk
retrieved in another execution may carry a different one. §26 therefore keeps it
out of the external API by default.

§24 Invariant (also Invariant 23, FR-C01, NFR-D01): every RetrievedEvidence must
be traceable back to its Document and Chunk.
"""

from __future__ import annotations

import abc
from dataclasses import dataclass

__all__ = ["RetrievedEvidence", "SourceLocation", "SourceRef"]


@dataclass(frozen=True, slots=True)
class SourceRef:
    """Where the evidence came from (§24).

    `source_type` stays a plain string here. The corpus-side enum (it includes `TXT`,
    the corpus-only plain-text post snapshot) is owned by `corpus-manifest-spec.md`
    and this module must not re-declare it (AGENTS.md §4 canonical ownership).

    `title` is **required**, not optional. F-004 requires the registered
    document's source metadata to be preserved and `api-specification.md` §6
    exposes the title in every external citation; an optional field would let an
    adapter build evidence with no title, and the API mapper would then have
    nothing to show and no way to tell "this document has no title" from "this
    path dropped it". Making it required moves that from a convention to a
    property of the type.
    """

    source_type: str
    title: str
    source_name: str
    source_uri: str | None = None

    def __post_init__(self) -> None:
        for name in ("source_type", "title", "source_name"):
            if not getattr(self, name).strip():
                raise ValueError(f"{name} must be non-empty")


class SourceLocation(abc.ABC):
    """Where inside the original document the chunk was (§24).

    §24 deliberately refuses to fix the concrete structure before the PDF / HWP /
    HTML material has been surveyed, so this stays an unpopulated marker type.
    Concrete subclasses are defined when the indexing pipeline lands (M2-3) and
    the available anchors are known — not guessed here.
    """

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class RetrievedEvidence:
    """One retrieved chunk together with its traceability (§23)."""

    evidence_id: str
    document_id: str
    chunk_id: str
    content: str
    source: SourceRef
    source_location: SourceLocation
    retrieval_score: float | None = None

    def __post_init__(self) -> None:
        for name in ("evidence_id", "document_id", "chunk_id", "content"):
            if not getattr(self, name).strip():
                raise ValueError(f"{name} must be non-empty")
