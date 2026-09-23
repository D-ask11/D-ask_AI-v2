"""Concrete `SourceLocation` types — §24.

§24 refuses to fix the structure of `SourceLocation` "PDF/HWP/HTML 실제 자료
조사 전에" — before the actual material has been surveyed. That survey has now
happened: the M1 `P0` baseline ran over the pilot corpus and its report records
exactly which anchors the extraction tools emit.

    PDF   physical pages, delimited by the form feed `pdftotext` emits
    HWP   `BodyText/Section{n}` streams, plus the paragraph count per section

So the two types below are not guesses; each field is an anchor that P0 already
produces and C0 already carries into every chunk. Nothing is invented for the
formats that were *not* surveyed:

  - HWP physical pages are not observable in the ParaText stream, so there is
    no page field on `SectionLocation` — P0 explicitly refuses to invent one.
  - HTML and HWPX are corpus `source_type` values (corpus-manifest-spec) that
    the P0-compatible parser does not support, so no anchor for them is known
    and none is declared here. Adding an `anchor`/`xpath` type before a parser
    exists would be exactly the guess §24 forbids.

Scope: this is the **internal** location representation that M2-4 generation
and citation read. §26 keeps the external API citation schema separate and it
is defined in `dask.api.v1` under `api-specification.md` §6.
"""

from __future__ import annotations

from dataclasses import dataclass

from dask.ai.retrieval.evidence import SourceLocation

__all__ = ["CharSpan", "PageLocation", "SectionLocation"]


@dataclass(frozen=True, slots=True)
class CharSpan:
    """Where the chunk sat in the parsed document text.

    Unicode code point offsets into the parsed text, half-open `[start, end)`,
    matching the character semantics C0 records. This is what lets a citation
    point at the chunk rather than at the whole page or section.
    """

    start: int
    end: int

    def __post_init__(self) -> None:
        if self.start < 0 or self.end < self.start:
            raise ValueError("char span must be a non-negative, ordered range")


@dataclass(frozen=True, slots=True)
class PageLocation(SourceLocation):
    """A physical page of a PDF, as `pdftotext` delimited it (1-based)."""

    page: int
    span: CharSpan

    def __post_init__(self) -> None:
        if self.page < 1:
            raise ValueError("page numbers are 1-based")


@dataclass(frozen=True, slots=True)
class SectionLocation(SourceLocation):
    """A `BodyText/Section{n}` stream of an HWP document (0-based).

    `stream` is kept alongside the index because it is the storage identity the
    extraction actually addressed; the index alone does not say where the text
    was read from.
    """

    section: int
    stream: str
    span: CharSpan

    def __post_init__(self) -> None:
        if self.section < 0:
            raise ValueError("section indices are 0-based")
        if not self.stream.strip():
            raise ValueError("stream must be non-empty")
