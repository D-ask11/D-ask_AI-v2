"""Parsing contract — §12 Knowledge / §31 Failure Boundary.

The production parser reproduces the observable behaviour of the M1 `P0`
baseline. `P0` is a *benchmark control*, not an adopted production parser
(retrieval-benchmark-plan §5.1) and ADR-002 keeps the parser `Proposed`, so this
module documents the shape P0 produces without claiming the decision is made.
The M1 implementation is frozen and is neither imported nor moved here.

P0's observable output per document is plain text plus the boundaries the tool
itself delimits — never boundaries the parser inferred:

    PDF   physical pages, delimited by the form feed `pdftotext` emits
    HWP   `BodyText/Section{n}` streams; HWP physical pages are *not*
          observable in the ParaText stream and are never invented
    HWPX  `Contents/section{n}.xml` entries (ADR-012); like HWP, no page exists
          in the package and none is invented. HWPX is *not* a P0 behaviour: P0
          never supported it, and it comes from a separate adapter
    TXT   the whole file as one `section` (ADR-013); a text file delimits nothing,
          so the parser infers no section and invents no page. Like HWPX it is
          *not* a P0 behaviour

Those boundaries are the only source-location anchors that exist downstream, so
carrying them is what makes FR-C01 source traceability reachable from a chunk.

Failure boundary (§31): a parse failure is a System Failure, never
`INSUFFICIENT_EVIDENCE`. `INSUFFICIENT_EVIDENCE` is an F-009 judgement about
retrieved evidence and has nothing to say about a document that could not be
read. `DocumentParseError` is therefore a `SystemFailure` with
`FailedComponent.PARSER`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol, runtime_checkable

from dask.errors import FailedComponent, SystemFailure
from dask.knowledge.document import SourceDocument

__all__ = [
    "DocumentParseError",
    "DocumentParserPort",
    "ParseFailureCode",
    "ParsedDocument",
    "TextBoundary",
]


class ParseFailureCode(StrEnum):
    """Runtime parse failures.

    A subset of P0's codes. P0 additionally reports `SOURCE_MISSING`,
    `SOURCE_INTEGRITY_MISMATCH` and `NON_DETERMINISTIC_OUTPUT`; none of the
    three is a runtime condition here. The first two verify a document against
    the corpus manifest's recorded bytes, which is a corpus-membership check
    the service does not perform — a `SourceDocument` carries its own content.
    The third records P0's repeat-extraction determinism *observation*, a
    benchmark protocol step, not per-request service behaviour.
    """

    UNSUPPORTED_SOURCE_TYPE = "UNSUPPORTED_SOURCE_TYPE"
    PARSER_EXECUTION_FAILED = "PARSER_EXECUTION_FAILED"
    EMPTY_OUTPUT = "EMPTY_OUTPUT"
    # Not a P0 code. P0 runs as a batch with no caller waiting, so it never
    # needed one; NFR-R02 forbids a request occupying resources on an
    # unbounded external wait, and a timeout must be distinguishable from a
    # tool that ran and failed.
    PARSER_TIMEOUT = "PARSER_TIMEOUT"


class DocumentParseError(SystemFailure):
    """A document could not be parsed (§31 System Failure, §32 attribution)."""

    def __init__(self, code: ParseFailureCode, detail: str) -> None:
        super().__init__(FailedComponent.PARSER, f"{code}: {detail}")
        self.code = code
        self.detail = detail


@dataclass(frozen=True, slots=True)
class TextBoundary:
    """One span of extracted text that the source tool itself delimited.

    `char_start`/`char_end` index into `ParsedDocument.text` as Python `str`
    Unicode code points, which is the character semantics the C0 baseline
    records. `stream` is the HWP storage stream identity and is absent for PDF,
    where the page number is the whole identity.

    `paragraph_count` is the number of `ParaText` records an HWP section was
    built from, which P0 records per section. It does not affect chunking or
    ranking, but it is part of what P0 observes about a boundary, so dropping
    it would make this an approximation of P0's output rather than a
    reproduction of it. It is `None` for PDF pages, where P0 records no
    equivalent.
    """

    boundary_type: str
    identity: int
    char_start: int
    char_end: int
    stream: str | None = None
    paragraph_count: int | None = None

    def __post_init__(self) -> None:
        if not self.boundary_type.strip():
            raise ValueError("boundary_type must be non-empty")
        if self.char_start > self.char_end:
            raise ValueError("boundary ends before it starts")
        if self.char_start < 0:
            raise ValueError("boundary offsets must not be negative")
        if self.paragraph_count is not None and self.paragraph_count < 0:
            raise ValueError("paragraph_count must not be negative")


@dataclass(frozen=True, slots=True)
class ParsedDocument:
    """Extracted text plus the boundaries behind it.

    No normalization, repair or table reconstruction is applied, matching the
    P0 baseline configuration (`normalization: none`,
    `table_reconstruction: false`). Normalizing here would silently create a
    parser that is *named* after P0 but does not behave like it.
    """

    document_id: str
    source_type: str
    text: str
    boundaries: tuple[TextBoundary, ...]

    def __post_init__(self) -> None:
        if not self.document_id.strip() or not self.source_type.strip():
            raise ValueError("document_id and source_type must be non-empty")
        previous_end = 0
        for boundary in self.boundaries:
            if not previous_end <= boundary.char_start <= boundary.char_end <= len(self.text):
                raise ValueError("boundaries overlap, are unordered, or exceed the text")
            previous_end = boundary.char_end


@runtime_checkable
class DocumentParserPort(Protocol):
    """Knowledge owns *when* a document is parsed, not *how* (§13)."""

    @property
    def supported_source_types(self) -> frozenset[str]:
        """The source types this adapter can extract text from.

        Distinct from corpus membership: a corpus document of an unsupported
        type stays in the corpus and is simply not indexable here
        (AGENTS.md §6).
        """
        ...

    def parse(self, document: SourceDocument) -> ParsedDocument:
        """Extract text and boundaries, or raise `DocumentParseError`."""
        ...
