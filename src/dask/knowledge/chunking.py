"""Chunk and the C0-compatible chunker — §12 Knowledge, F-005.

The production chunker reproduces the observable behaviour of the M1 `C0`
baseline, which ADR-002 §4 accepted as the Phase 1 chunking strategy for the
(Kanana, C0) pair. The M1
implementation stays frozen under `scripts/` and is neither imported nor moved.

The frozen C0 configuration, as recorded in the Stage 2 run artifacts:

    method              fixed-size character chunking
    chunk_size          800
    overlap             0
    character_semantics Python str Unicode code points
    normalization       none
    PDF_boundary        physical page
    HWP_boundary        BodyText section
    empty_boundary      no chunks
    final_short_chunk   retain
    ordinal             zero-based within boundary
    chunk_id            "c0-" + SHA-256 of canonical JSON
                        [document_id, boundary_type, boundary_identity, ordinal]
    ordering            document_id ascending, boundary identity ascending,
                        ordinal ascending

Two consequences are easy to lose and are load-bearing:

1. Slicing happens **inside each boundary**, never across one. A page or
   section shorter than 800 characters yields one short chunk; the remainder of
   the budget is not filled from the next page. This is what keeps every chunk
   attributable to exactly one source location.
2. `chunk_id` is a hash of *identity*, not of content. Two byte-identical
   chunks in different documents get different IDs — which is precisely why the
   `academic-calendar` shared-chunk case produces exact document-score ties
   rather than collapsing into one chunk.

HWPX (ADR-012) is not part of the frozen C0 record — C0 never saw one. It is added
as a third source type that reuses the same slicing: one boundary per
`Contents/section{n}.xml`, sliced inside the boundary at the same 800 characters
with no overlap, same `chunk_id` recipe. Nothing a PDF or an HWP produces changes.

TXT (ADR-013) is added the same way: one section boundary over the whole text,
sliced inside it at the same 800 characters with no overlap. A text file stores no
page and no inner section, so the chunks of one TXT document differ only by ordinal.

M2-3 does not tune any of this. Changing a value here would silently break
comparability with every frozen M1 artifact.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from dask.knowledge.parsing import ParsedDocument

__all__ = [
    "C0_CHUNK_SIZE",
    "C0_OVERLAP",
    "Chunk",
    "ChunkingError",
    "chunk_document",
    "chunk_id",
]

C0_CHUNK_SIZE = 800
C0_OVERLAP = 0

# C0 derives the boundary kind from the source type; a PDF is chunked per
# physical page, an HWP per BodyText section, an HWPX (ADR-012) per
# `Contents/section{n}.xml` and a TXT (ADR-013) as one section — a section in every
# case but the PDF.
_BOUNDARY_TYPE_BY_SOURCE_TYPE = {
    "PDF": "page",
    "HWP": "section",
    "HWPX": "section",
    "TXT": "section",
}

# A section index starts at 0, a page number at 1 — the identities the
# respective tools actually emit.
_MINIMUM_IDENTITY = {"page": 1, "section": 0}

# The storage identity each extraction addresses. A section boundary must name the
# stream of *its own* source type, so a stream from another format is refused.
_SECTION_STREAM_BY_SOURCE_TYPE = {
    "HWP": "BodyText/Section{index}",
    "HWPX": "Contents/section{index}.xml",
    "TXT": "text",
}


# A source type whose text has no inner structure the tool delimits: one section, and
# it is section 0. A second one would be a boundary the parser invented (ADR-013).
_SINGLE_SECTION_TYPES = frozenset({"TXT"})


class ChunkingError(ValueError):
    """Boundary input that C0 refuses to slice."""


def _canonical_bytes(value: object) -> bytes:
    """The C0 canonical JSON encoding, byte for byte."""
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")


def chunk_id(document_id: str, boundary_type: str, boundary_identity: int, ordinal: int) -> str:
    """The frozen C0 chunk identity."""
    payload = _canonical_bytes([document_id, boundary_type, boundary_identity, ordinal])
    return "c0-" + hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True, slots=True)
class Chunk:
    """One searchable chunk (§12), satisfying `ChunkRef` and FR-C01.

    `content` carries the raw sliced text; C0 applies no normalization, so it
    is exactly the code points of the parsed document in `[char_start,
    char_end)`. `char_start`/`char_end` are offsets into the *whole* parsed
    document text, not into the boundary, so a chunk can be located without
    re-deriving boundary arithmetic.
    """

    chunk_id: str
    document_id: str
    source_type: str
    chunk_ordinal: int
    content: str
    boundary_type: str
    boundary_identity: int
    char_start: int
    char_end: int
    stream: str | None = None

    def __post_init__(self) -> None:
        for name in ("chunk_id", "document_id", "content"):
            if not getattr(self, name):
                raise ValueError(f"{name} must be non-empty")
        if self.char_end - self.char_start != len(self.content):
            raise ValueError("chunk offsets disagree with its content length")


def chunk_document(parsed: ParsedDocument) -> tuple[Chunk, ...]:
    """Slice one parsed document into C0 chunks.

    Deterministic: the same `ParsedDocument` always yields the same chunks, in
    the same order, with the same IDs.
    """
    kind = _BOUNDARY_TYPE_BY_SOURCE_TYPE.get(parsed.source_type)
    if kind is None:
        raise ChunkingError(f"C0 chunks PDF/HWP/HWPX/TXT, not {parsed.source_type}")
    boundaries = sorted(parsed.boundaries, key=lambda b: b.identity)
    if parsed.source_type in _SINGLE_SECTION_TYPES and (
        len(boundaries) != 1 or boundaries[0].identity != 0
    ):
        raise ChunkingError(f"{parsed.source_type} has exactly one section, section 0")
    seen: set[int] = set()
    chunks: list[Chunk] = []
    previous_end = 0
    for boundary in boundaries:
        identity = boundary.identity
        if type(identity) is not int or identity < _MINIMUM_IDENTITY[kind]:
            raise ChunkingError("invalid boundary identity")
        if identity in seen:
            raise ChunkingError("duplicate boundary identity")
        seen.add(identity)
        if boundary.boundary_type != kind:
            raise ChunkingError(f"{parsed.source_type} boundary must be a {kind}")
        start, end = boundary.char_start, boundary.char_end
        if not previous_end <= start <= end <= len(parsed.text):
            raise ChunkingError("invalid or overlapping boundary span")
        previous_end = end
        if kind == "section":
            template = _SECTION_STREAM_BY_SOURCE_TYPE[parsed.source_type]
            if boundary.stream != template.format(index=identity):
                raise ChunkingError("section stream identity mismatch")
        elif boundary.stream is not None:
            raise ChunkingError("a page boundary carries no stream")
        # An empty boundary produces no chunks; a final short one is retained.
        for ordinal, offset in enumerate(range(start, end, C0_CHUNK_SIZE)):
            content = parsed.text[offset : min(offset + C0_CHUNK_SIZE, end)]
            chunks.append(
                Chunk(
                    chunk_id=chunk_id(parsed.document_id, kind, identity, ordinal),
                    document_id=parsed.document_id,
                    source_type=parsed.source_type,
                    chunk_ordinal=ordinal,
                    content=content,
                    boundary_type=kind,
                    boundary_identity=identity,
                    char_start=offset,
                    char_end=offset + len(content),
                    stream=boundary.stream,
                )
            )
    identities = [c.chunk_id for c in chunks]
    if len(set(identities)) != len(identities):
        raise ChunkingError("duplicate chunk_id")
    return tuple(chunks)
