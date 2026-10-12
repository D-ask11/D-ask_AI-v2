"""Document indexing orchestration — §13 / §35 UC-003, F-005.

    Document → Parse → Chunk → EmbeddingPort → SearchIndexPort

Driven with fake ports so the orchestration itself is what is under test: that
Knowledge calls the stages in order, that it owns none of their implementations,
and that infrastructure failures propagate rather than being degraded.
"""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import PageLocation, SectionLocation
from dask.errors import FailedComponent, SystemFailure
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import DocumentIndexingService
from dask.knowledge.parsing import DocumentParseError, ParsedDocument, ParseFailureCode, TextBoundary


class FakeParser:
    supported_source_types = frozenset({"PDF", "HWP"})

    def __init__(self, parsed: ParsedDocument | None = None, error: Exception | None = None):
        self._parsed = parsed
        self._error = error
        self.calls: list[str] = []

    def parse(self, document: SourceDocument) -> ParsedDocument:
        self.calls.append(document.document_id)
        if self._error is not None:
            raise self._error
        assert self._parsed is not None
        return self._parsed


class FakeEmbedding:
    def __init__(self, error: Exception | None = None):
        self.documents: list[str] = []
        self.queries: list[str] = []
        self._error = error

    def embed_documents(self, texts: Sequence[str]):
        if self._error is not None:
            raise self._error
        self.documents.extend(texts)
        return [[float(len(text)), 1.0] for text in texts]

    def embed_query(self, text: str):
        if self._error is not None:
            raise self._error
        self.queries.append(text)
        return [1.0, 0.0]


class FakeIndex:
    def __init__(self, error: Exception | None = None):
        self.calls: list[tuple] = []
        self._error = error

    def index(self, chunks, vectors, metadata) -> None:
        if self._error is not None:
            raise self._error
        self.calls.append((tuple(chunks), tuple(vectors), tuple(metadata)))


PDF_DOCUMENT = SourceDocument(
    document_id="academic-calendar-2026-0223",
    source_type="PDF",
    title="2026학년도 연간 학사일정 안내",
    source_name="2026학년도 연간 학사일정.pdf",
    source_uri="https://example.invalid/notice",
    content=b"%PDF-1.4 ...",
)

PARSED_PDF = ParsedDocument(
    document_id=PDF_DOCUMENT.document_id,
    source_type="PDF",
    text="a" * 900 + "b" * 100,
    boundaries=(TextBoundary("page", 1, 0, 900), TextBoundary("page", 2, 900, 1000)),
)


def service(parser=None, embedding=None, index=None):
    parser = parser or FakeParser(PARSED_PDF)
    embedding = embedding or FakeEmbedding()
    index = index or FakeIndex()
    return DocumentIndexingService(parser, embedding, index), parser, embedding, index


def test_a_document_is_parsed_chunked_embedded_and_indexed_in_order() -> None:
    indexing, parser, embedding, index = service()
    result = indexing.index_document(PDF_DOCUMENT)

    assert parser.calls == [PDF_DOCUMENT.document_id]
    # page 1 → 800 + 100, page 2 → 100
    assert result.chunk_count == 3
    assert result.boundary_count == 2
    assert result.document_id == PDF_DOCUMENT.document_id
    assert len(embedding.documents) == 3
    (chunks, vectors, metadata), = index.calls
    assert len(chunks) == len(vectors) == len(metadata) == 3
    # The chunk text reaching the embedding port is the text reaching the index.
    assert [c.content for c in chunks] == embedding.documents


def test_the_title_travels_inside_the_source_ref() -> None:
    # It used to be a second top-level metadata key that no search adapter read
    # back, so a citation had no title to display. Carrying it in `SourceRef`
    # means a store that copies the ref whole cannot drop it.
    indexing, _, _, index = service()
    indexing.index_document(PDF_DOCUMENT)
    (_, _, metadata), = index.calls
    assert all(set(entry) == {"source", "source_location"} for entry in metadata)
    assert all(entry["source"].title == PDF_DOCUMENT.title for entry in metadata)


def test_indexed_chunks_carry_fr_c01_source_traceability() -> None:
    indexing, _, _, index = service()
    indexing.index_document(PDF_DOCUMENT)
    (chunks, _, metadata), = index.calls
    for chunk, entry in zip(chunks, metadata, strict=True):
        assert chunk.document_id == PDF_DOCUMENT.document_id
        source = entry["source"]
        assert isinstance(source, SourceRef)
        assert source.source_type == "PDF"
        assert source.title == PDF_DOCUMENT.title
        assert source.source_name == PDF_DOCUMENT.source_name
        assert source.source_uri == PDF_DOCUMENT.source_uri
        location = entry["source_location"]
        assert isinstance(location, PageLocation)
        assert location.page == chunk.boundary_identity
        assert (location.span.start, location.span.end) == (chunk.char_start, chunk.char_end)


def test_an_hwp_document_is_located_by_section_not_by_an_invented_page() -> None:
    parsed = ParsedDocument(
        document_id="afterschool-fee-2026-s1",
        source_type="HWP",
        text="x" * 50,
        boundaries=(TextBoundary("section", 0, 0, 50, stream="BodyText/Section0"),),
    )
    indexing, _, _, index = service(parser=FakeParser(parsed))
    indexing.index_document(
        SourceDocument(
            document_id="afterschool-fee-2026-s1", source_type="HWP",
            title="수강료 납부 안내", source_name="가정통신문.hwp", content=b"hwp",
        )
    )
    (_, _, metadata), = index.calls
    location = metadata[0]["source_location"]
    assert isinstance(location, SectionLocation)
    assert (location.section, location.stream) == (0, "BodyText/Section0")


def test_an_hwpx_document_is_located_by_section_and_never_by_a_page() -> None:
    parsed = ParsedDocument(
        document_id="curriculum-plan-2026-credit-s2",
        source_type="HWPX",
        text="x" * 1700,
        boundaries=(TextBoundary("section", 0, 0, 1700, stream="Contents/section0.xml"),),
    )
    indexing, _, _, index = service(parser=FakeParser(parsed))
    indexing.index_document(
        SourceDocument(
            document_id="curriculum-plan-2026-credit-s2", source_type="HWPX",
            title="학점이수 안내", source_name="안내.hwpx", content=b"PK",
        )
    )
    (chunks, _, metadata), = index.calls
    assert len(chunks) == 3
    for chunk, entry in zip(chunks, metadata, strict=True):
        source = entry["source"]
        assert isinstance(source, SourceRef) and source.source_type == "HWPX"
        location = entry["source_location"]
        assert isinstance(location, SectionLocation)
        assert (location.section, location.stream) == (0, "Contents/section0.xml")
        assert (location.span.start, location.span.end) == (chunk.char_start, chunk.char_end)


def test_a_parse_failure_propagates_as_a_system_failure() -> None:
    failure = DocumentParseError(ParseFailureCode.PARSER_EXECUTION_FAILED, "pdftotext: exit 1")
    indexing, _, embedding, index = service(parser=FakeParser(error=failure))
    with pytest.raises(DocumentParseError) as caught:
        indexing.index_document(PDF_DOCUMENT)
    assert caught.value.component is FailedComponent.PARSER
    # Nothing downstream ran, so no partial document reached the index.
    assert embedding.documents == []
    assert index.calls == []


def test_an_embedding_failure_propagates_and_indexes_nothing() -> None:
    failure = SystemFailure(FailedComponent.EXTERNAL_PROVIDER, "model unavailable")
    indexing, _, _, index = service(embedding=FakeEmbedding(error=failure))
    with pytest.raises(SystemFailure) as caught:
        indexing.index_document(PDF_DOCUMENT)
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert index.calls == []


def test_an_index_failure_propagates() -> None:
    failure = SystemFailure(FailedComponent.SEARCH_STORE, "store unavailable")
    indexing, _, _, _ = service(index=FakeIndex(error=failure))
    with pytest.raises(SystemFailure) as caught:
        indexing.index_document(PDF_DOCUMENT)
    assert caught.value.component is FailedComponent.SEARCH_STORE


def test_a_document_with_no_chunkable_content_is_not_reported_as_indexed() -> None:
    empty = ParsedDocument(
        document_id="d", source_type="PDF", text="   ",
        boundaries=(TextBoundary("page", 1, 0, 0),),
    )
    indexing, _, _, index = service(parser=FakeParser(empty))
    with pytest.raises(ValueError, match="no chunks"):
        indexing.index_document(
            SourceDocument(document_id="d", source_type="PDF", title="t",
                           source_name="n", content=b"x")
        )
    assert index.calls == []


def test_indexing_is_deterministic() -> None:
    first, _, _, first_index = service()
    second, _, _, second_index = service()
    assert first.index_document(PDF_DOCUMENT) == second.index_document(PDF_DOCUMENT)
    assert [c.chunk_id for c in first_index.calls[0][0]] == [
        c.chunk_id for c in second_index.calls[0][0]
    ]
