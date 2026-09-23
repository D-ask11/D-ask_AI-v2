"""SourceDocument — the runtime document Knowledge indexes (§12, F-004).

This is the *runtime application* document, deliberately **not** the evaluation
corpus manifest record. `corpus-manifest-spec.md` is the sole owner of corpus
membership and corpus-level metadata (`topic_slug`, `published_at`,
`target_academic_year`, `supersedes`, `local_path`, `sha256`, …); reusing that
record as the service model would move ownership of corpus semantics into the
application. The fields below are only what F-004 and §24 already require of a
registered document:

    F-004  고유 식별자 / 원본 출처 Metadata 보존
    §24    SourceRef = source_type + title + source_name + source_uri?
    §12    Phase 1 fixes visibility = public, so it is not a field yet.

`source_type` stays a plain string for the same reason `SourceRef.source_type`
does: the `PDF | HTML | HWP | HWPX` enum belongs to `corpus-manifest-spec.md`
and must not be re-declared here (AGENTS.md §4). Which of those a *parser*
actually supports is a separate question, answered by the parser adapter — and
corpus membership is explicitly distinct from parser support (AGENTS.md §6).
"""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["SourceDocument"]


@dataclass(frozen=True, slots=True)
class SourceDocument:
    """A registered document, together with the bytes to be parsed.

    `content` is the original source bytes rather than a path: parsing is an
    infrastructure concern and the domain should not decide where a document
    lives. Adapters that drive a file-based tool materialize it themselves.
    """

    document_id: str
    source_type: str
    title: str
    source_name: str
    content: bytes
    source_uri: str | None = None

    def __post_init__(self) -> None:
        for name in ("document_id", "source_type", "title", "source_name"):
            if not getattr(self, name).strip():
                raise ValueError(f"{name} must be non-empty")
        if self.source_uri is not None and not self.source_uri.strip():
            raise ValueError("source_uri must be null or non-empty")
        if not self.content:
            raise ValueError("content must be non-empty")
