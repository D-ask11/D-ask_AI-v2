"""Citation and ResponseResult — §25 / §30.

§25 Internal Citation carries **only** `evidence_id`, and its Invariant (also
Invariant 24) is that a citation may reference nothing but a RetrievedEvidence
of the *current* AIExecutionResult. Denormalized display fields belong to the
API view (§26) and the observability view (§27), not to this type.

The external API citation schema is owned by `api-specification.md` §6 and its
separate model lives in `dask.api.v1.schemas`. This internal module deliberately
does not import or reproduce that transport type.

§30 consistency, enforced in `AIExecutionResult`:

    EvidenceDecision = SUFFICIENT    ↔ ResponseResult = GROUNDED_ANSWER
    EvidenceDecision = INSUFFICIENT  ↔ ResponseResult = INSUFFICIENT_EVIDENCE
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum

__all__ = ["Citation", "ResponseResult", "ResponseType"]


class ResponseType(StrEnum):
    GROUNDED_ANSWER = "GROUNDED_ANSWER"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"


@dataclass(frozen=True, slots=True)
class Citation:
    """Internal citation (§25): a normalized reference, nothing more."""

    evidence_id: str

    def __post_init__(self) -> None:
        if not self.evidence_id.strip():
            raise ValueError("evidence_id must be non-empty")


@dataclass(frozen=True, slots=True)
class ResponseResult:
    """§30. A ResponseResult exists for INSUFFICIENT_EVIDENCE too — only the
    grounded generation step is skipped (§29, §30)."""

    response_type: ResponseType
    content: str
    citations: tuple[Citation, ...] = ()
    generation_metadata: Mapping[str, object] | None = field(default=None)

    def __post_init__(self) -> None:
        if not self.content.strip():
            raise ValueError("content must be non-empty")
        if self.response_type is ResponseType.GROUNDED_ANSWER and not self.citations:
            raise ValueError("GROUNDED_ANSWER must carry at least one citation")
        if self.response_type is ResponseType.INSUFFICIENT_EVIDENCE and self.citations:
            # §29 does not run grounded generation on this path, so no evidence
            # was used as an answer basis; F-008 AC and NFR-AI03 both forbid
            # presenting a citation that is not an actual answer basis.
            raise ValueError("INSUFFICIENT_EVIDENCE must not carry citations")
        ids = [citation.evidence_id for citation in self.citations]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate citation evidence_id")
