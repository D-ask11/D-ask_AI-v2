"""TxtParser and the TXT source type — ADR-013.

A TXT source is the UTF-8 text body of an official web post. What matters is (a)
that the text the chunker sees is the file's text and nothing else, (b) that the
one section it carries is cited without inventing a page, and (c) that every way a
file can be wrong is a named, fail-closed parse failure.
"""

from __future__ import annotations

import pytest

from dask.ai.generation.prompt import _location_label
from dask.ai.retrieval.evidence import RetrievedEvidence, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.application.assistant_result import AssistantResultProjectionError, _page
from dask.composition_root.config import Settings
from dask.composition_root.wiring import build_parser
from dask.infrastructure.parsing.composite import CompositeDocumentParser
from dask.infrastructure.parsing.txt import MAX_TEXT_BYTES, TEXT_STREAM, TxtParser
from dask.knowledge.chunking import C0_CHUNK_SIZE, ChunkingError, chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    DocumentParserPort,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)
from dask.knowledge.source_type import detect_source_type


def doc(content: bytes, source_type: str = "TXT") -> SourceDocument:
    return SourceDocument(
        document_id="dormitory-life-2026", source_type=source_type, title="t",
        source_name="n.txt", content=content,
    )


def parse(text: str | bytes):
    content = text.encode("utf-8") if isinstance(text, str) else text
    return TxtParser().parse(doc(content))


def failure(content: bytes) -> DocumentParseError:
    with pytest.raises(DocumentParseError) as raised:
        TxtParser().parse(doc(content))
    return raised.value


# ----------------------------------------------------------- the port and the text


def test_it_is_a_document_parser_port_that_owns_only_txt() -> None:
    parser = TxtParser()
    assert isinstance(parser, DocumentParserPort)
    assert parser.supported_source_types == frozenset({"TXT"})


def test_the_text_is_the_non_blank_lines_verbatim_joined_by_newline() -> None:
    parsed = parse("Ⅰ. 시설\n \n• 학습실  이용\n\n\n  들여쓴 줄  \n")
    # Blank and single-space lines are dropped; every other line keeps its own spaces.
    assert parsed.text == "Ⅰ. 시설\n• 학습실  이용\n  들여쓴 줄  "
    assert parsed.source_type == "TXT" and parsed.document_id == "dormitory-life-2026"


def test_line_endings_are_normalized_and_other_separators_are_not_line_ends() -> None:
    assert parse("가\r\n나\r다\n라").text == "가\n나\n다\n라"
    # Form feed, vertical tab and the Unicode line separator are characters of the
    # text here, not line ends: `str.splitlines()` would have split on them.
    assert parse("가\x0c나\x0b다 라").text == "가\x0c나\x0b다 라"


def test_a_non_breaking_space_line_is_blank() -> None:
    assert parse("가\n \n나").text == "가\n나"


def test_it_is_deterministic() -> None:
    content = "가\n나\n".encode()
    assert parse(content) == parse(content)


def test_one_section_boundary_covers_the_whole_text() -> None:
    parsed = parse("가나다\n라마바\n \n사")
    assert parsed.boundaries == (
        TextBoundary("section", 0, 0, len(parsed.text), stream=TEXT_STREAM, paragraph_count=3),
    )
    assert TEXT_STREAM == "text"


# ------------------------------------------------------------------ fail closed


@pytest.mark.parametrize(
    ("content", "detail"),
    [
        (b"\xef\xbb\xbf\xea\xb0\x80", "byte-order mark"),
        (b"\xea\xb0\x80\x00\xeb\x82\x98", "NUL byte"),
        (b"\xea\xb0\x80\xff\xfe", "not valid UTF-8 (byte 3)"),
        ("가".encode("euc-kr"), "not valid UTF-8"),
        (b"a" * (MAX_TEXT_BYTES + 1), "exceeds"),
    ],
)
def test_a_wrong_file_is_a_named_parser_failure(content: bytes, detail: str) -> None:
    error = failure(content)
    assert error.code is ParseFailureCode.PARSER_EXECUTION_FAILED
    assert error.detail.startswith("txt: ") and detail in error.detail


def test_a_file_at_the_size_limit_is_read() -> None:
    assert len(parse(b"a" * MAX_TEXT_BYTES).text) == MAX_TEXT_BYTES


@pytest.mark.parametrize("content", [b"   \n\n \t\n", "\u00a0\n".encode()])  # `SourceDocument` refuses b"" itself
def test_a_file_with_no_text_is_empty_output(content: bytes) -> None:
    assert failure(content).code is ParseFailureCode.EMPTY_OUTPUT


def test_another_source_type_is_refused_by_name() -> None:
    with pytest.raises(DocumentParseError) as raised:
        TxtParser().parse(doc(b"x", "PDF"))
    assert raised.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE


# ----------------------------------------------------------- the production parser


def test_the_composite_routes_txt_to_the_txt_adapter_only() -> None:
    parser = build_parser(Settings())
    assert parser.supported_source_types >= {"PDF", "HWP", "HWPX", "TXT"}
    assert parser.parse(doc("가\n나".encode())) == TxtParser().parse(doc("가\n나".encode()))
    with pytest.raises(DocumentParseError) as raised:  # a TXT never reaches the PDF tool
        CompositeDocumentParser([_PdfOnly()]).parse(doc(b"x"))
    assert raised.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE


class _PdfOnly:
    supported_source_types = frozenset({"PDF"})

    def parse(self, document):  # pragma: no cover - never reached
        raise AssertionError


# ------------------------------------------------------------------- C0 chunking


def test_chunks_slice_inside_the_one_section_at_c0_size_with_no_overlap() -> None:
    parsed = parse("가" * 1700)
    chunks = chunk_document(parsed)
    assert [len(c.content) for c in chunks] == [C0_CHUNK_SIZE, C0_CHUNK_SIZE, 100]
    assert [c.chunk_ordinal for c in chunks] == [0, 1, 2]
    assert "".join(c.content for c in chunks) == parsed.text
    assert {(c.boundary_type, c.boundary_identity, c.stream) for c in chunks} == {("section", 0, "text")}
    assert [(c.char_start, c.char_end) for c in chunks] == [(0, 800), (800, 1600), (1600, 1700)]
    assert len({c.chunk_id for c in chunks}) == 3


def test_a_txt_with_two_sections_is_refused() -> None:
    parsed = ParsedDocument("d", "TXT", "abcdef", (
        TextBoundary("section", 0, 0, 3, stream="text"), TextBoundary("section", 1, 3, 6, stream="text"),
    ))
    with pytest.raises(ChunkingError, match="exactly one section"):
        chunk_document(parsed)


def test_a_short_text_is_one_chunk() -> None:
    assert [c.content for c in chunk_document(parse("가나다"))] == ["가나다"]


@pytest.mark.parametrize(
    "boundary",
    [
        TextBoundary("page", 1, 0, 3),  # a TXT has no page
        TextBoundary("section", 0, 0, 3, stream="BodyText/Section0"),  # another format's stream
        TextBoundary("section", 0, 0, 3, stream="Contents/section0.xml"),
        TextBoundary("section", 0, 0, 3),  # no stream
        TextBoundary("section", 1, 0, 3, stream="text"),  # a TXT has only section 0
    ],
)
def test_the_chunker_refuses_a_txt_boundary_of_another_shape(boundary: TextBoundary) -> None:
    with pytest.raises(ChunkingError):
        chunk_document(ParsedDocument("d", "TXT", "abc", (boundary,)))


# ------------------------------------------------------------- citation, no page


def evidence(source_type: str, location) -> RetrievedEvidence:
    return RetrievedEvidence(
        evidence_id="e1", document_id="dormitory-life-2026", chunk_id="c0-x", content="내용",
        retrieval_score=1.0,
        source=SourceRef(source_type=source_type, title="2026학년도 우정관 생활 안내",
                         source_name="n.txt", source_uri="https://dsmhs.djsch.kr/x"),
        source_location=location,
    )


SECTION = SectionLocation(section=0, stream="text", span=CharSpan(0, 2))


def test_a_txt_citation_has_no_page_and_requires_its_section_location() -> None:
    assert _page(evidence("TXT", SECTION)) is None
    for wrong in (PageLocation(page=1, span=CharSpan(0, 2)), None):
        with pytest.raises(AssistantResultProjectionError, match="TXT citation requires a SectionLocation"):
            _page(evidence("TXT", wrong))


def test_a_txt_evidence_block_carries_no_made_up_location_label() -> None:
    assert _location_label(evidence("TXT", SECTION)) is None
    # The labels of the other formats are unchanged.
    assert _location_label(evidence("HWPX", SectionLocation(0, "Contents/section0.xml", CharSpan(0, 2)))) == (
        "Contents/section0.xml"
    )
    assert _location_label(evidence("PDF", PageLocation(page=3, span=CharSpan(0, 2)))) == "3쪽"


def test_plain_text_is_never_detected_as_an_upload() -> None:
    # ADR-013 §3.8: TXT is a corpus (manifest) source type only. The upload path decides the
    # type from the bytes, and plain text has no signature, so no text is ever accepted there.
    for content in ("2026학년도 생활 안내\n".encode(), b"plain ascii text\n", b"%PDF".replace(b"%", b"x")):
        assert detect_source_type(content) is None
