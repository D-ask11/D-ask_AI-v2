"""C0-compatible chunker — behaviour and equivalence with the frozen M1 C0.

The strongest available check is the last test: the production chunker is run
over P0's recorded output for all seven pilot documents and compared, chunk for
chunk, against the frozen C0 payload — identities, offsets, boundaries and text.
That payload is a committed M1 artifact and is only ever read.
"""

from __future__ import annotations

import pytest

from dask.knowledge.chunking import (
    C0_CHUNK_SIZE,
    C0_OVERLAP,
    ChunkingError,
    chunk_document,
    chunk_id,
)
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from tests_app import m1_baseline


def pdf(text: str, *spans: tuple[int, int]) -> ParsedDocument:
    return ParsedDocument(
        document_id="doc-1",
        source_type="PDF",
        text=text,
        boundaries=tuple(
            TextBoundary("page", i, char_start=s, char_end=e)
            for i, (s, e) in enumerate(spans, start=1)
        ),
    )


def test_the_frozen_c0_constants_match_the_recorded_control() -> None:
    config = m1_baseline.stage2_control_config("chunking")["config"]
    assert config["chunk_size"] == C0_CHUNK_SIZE
    assert config["overlap"] == C0_OVERLAP
    assert config["method"] == "fixed-size character chunking"
    assert config["normalization"] == "none"
    assert config["final_short_chunk"] == "retain"
    assert config["empty_boundary"] == "no chunks"


def test_a_boundary_is_sliced_into_800_character_chunks_without_overlap() -> None:
    text = "a" * 1800
    chunks = chunk_document(pdf(text, (0, 1800)))
    assert [len(c.content) for c in chunks] == [800, 800, 200]
    assert [c.chunk_ordinal for c in chunks] == [0, 1, 2]
    # No overlap: the concatenation reconstructs the boundary exactly.
    assert "".join(c.content for c in chunks) == text
    assert [(c.char_start, c.char_end) for c in chunks] == [(0, 800), (800, 1600), (1600, 1800)]


def test_slicing_never_crosses_a_boundary() -> None:
    # Two short pages stay two chunks; the second does not top up the first.
    chunks = chunk_document(pdf("a" * 10 + "b" * 10, (0, 10), (10, 20)))
    assert [c.content for c in chunks] == ["a" * 10, "b" * 10]
    assert [c.boundary_identity for c in chunks] == [1, 2]
    assert all(c.chunk_ordinal == 0 for c in chunks)


def test_a_final_short_chunk_is_retained() -> None:
    chunks = chunk_document(pdf("a" * 801, (0, 801)))
    assert [len(c.content) for c in chunks] == [800, 1]


def test_an_empty_boundary_produces_no_chunks() -> None:
    chunks = chunk_document(pdf("abc", (0, 0), (0, 3)))
    assert [c.boundary_identity for c in chunks] == [2]


def test_chunk_ids_are_identity_derived_and_deterministic() -> None:
    first = chunk_document(pdf("a" * 900, (0, 900)))
    again = chunk_document(pdf("a" * 900, (0, 900)))
    assert [c.chunk_id for c in first] == [c.chunk_id for c in again]
    assert all(c.chunk_id.startswith("c0-") and len(c.chunk_id) == 67 for c in first)
    # Identity, not content: the same text under a different identity hashes
    # differently, which is what keeps duplicated pages distinguishable.
    assert chunk_id("doc-1", "page", 1, 0) != chunk_id("doc-2", "page", 1, 0)
    assert chunk_id("doc-1", "page", 1, 0) != chunk_id("doc-1", "page", 2, 0)
    assert chunk_id("doc-1", "page", 1, 0) != chunk_id("doc-1", "section", 1, 0)


def test_byte_identical_text_in_two_documents_keeps_distinct_chunk_ids() -> None:
    # The `academic-calendar` shared-chunk limitation (ADR-001 §5.1) depends on
    # this: identical chunks stay separate rows, producing a document-score tie
    # rather than collapsing.
    left = chunk_document(pdf("same text", (0, 9)))
    right = chunk_document(
        ParsedDocument("doc-2", "PDF", "same text", (TextBoundary("page", 1, 0, 9),))
    )
    assert left[0].content == right[0].content
    assert left[0].chunk_id != right[0].chunk_id


def test_every_chunk_carries_document_and_boundary_traceability() -> None:
    chunks = chunk_document(
        ParsedDocument(
            "doc-hwp",
            "HWP",
            "x" * 50,
            (TextBoundary("section", 0, 0, 50, stream="BodyText/Section0"),),
        )
    )
    (chunk,) = chunks
    assert chunk.document_id == "doc-hwp"
    assert chunk.source_type == "HWP"
    assert (chunk.boundary_type, chunk.boundary_identity) == ("section", 0)
    assert chunk.stream == "BodyText/Section0"
    assert (chunk.char_start, chunk.char_end) == (0, 50)


def test_boundary_identities_must_be_valid() -> None:
    with pytest.raises(ChunkingError, match="invalid boundary identity"):
        chunk_document(
            ParsedDocument("doc-1", "PDF", "abc", (TextBoundary("page", 0, 0, 3),))
        )
    with pytest.raises(ChunkingError, match="duplicate boundary identity"):
        chunk_document(
            ParsedDocument("doc-1", "PDF", "abcdef",
                           (TextBoundary("page", 1, 0, 3), TextBoundary("page", 1, 3, 6)))
        )


def test_a_section_stream_must_identify_its_own_section() -> None:
    with pytest.raises(ChunkingError, match="stream identity mismatch"):
        chunk_document(
            ParsedDocument("doc-1", "HWP", "abc",
                           (TextBoundary("section", 0, 0, 3, stream="BodyText/Section7"),))
        )


def hwpx(text: str, *sections: tuple[int, int, int]) -> ParsedDocument:
    """(identity, start, end) per section, each with the HWPX stream it was read from."""
    return ParsedDocument(
        document_id="doc-hwpx",
        source_type="HWPX",
        text=text,
        boundaries=tuple(
            TextBoundary("section", i, s, e, stream=f"Contents/section{i}.xml")
            for i, s, e in sections
        ),
    )


def test_an_hwpx_section_is_chunked_with_the_same_c0_slicing() -> None:
    # 1700 characters in one section -> ceil(1700 / 800) = 3 chunks, as for HWP.
    chunks = chunk_document(hwpx("가" * 1700, (0, 0, 1700)))
    assert [len(c.content) for c in chunks] == [800, 800, 100]
    assert [c.chunk_ordinal for c in chunks] == [0, 1, 2]
    assert {(c.boundary_type, c.boundary_identity, c.stream, c.source_type) for c in chunks} == {
        ("section", 0, "Contents/section0.xml", "HWPX")
    }
    assert [(c.char_start, c.char_end) for c in chunks] == [(0, 800), (800, 1600), (1600, 1700)]
    assert C0_CHUNK_SIZE == 800 and C0_OVERLAP == 0


def test_hwpx_chunks_never_cross_a_section_boundary() -> None:
    chunks = chunk_document(hwpx("a" * 500 + "\n" + "b" * 500, (0, 0, 500), (1, 501, 1001)))
    assert [(c.boundary_identity, c.content[0], len(c.content)) for c in chunks] == [
        (0, "a", 500),
        (1, "b", 500),
    ]


def test_hwpx_chunk_ids_follow_the_c0_identity_recipe() -> None:
    (chunk,) = chunk_document(hwpx("가나다", (0, 0, 3)))
    assert chunk.chunk_id == chunk_id("doc-hwpx", "section", 0, 0)


def test_an_hwpx_section_must_name_its_own_hwpx_stream() -> None:
    for stream in ("Contents/section7.xml", "BodyText/Section0"):
        with pytest.raises(ChunkingError, match="stream identity mismatch"):
            chunk_document(
                ParsedDocument("doc-1", "HWPX", "abc",
                               (TextBoundary("section", 0, 0, 3, stream=stream),))
            )


def test_an_hwp_section_cannot_carry_an_hwpx_stream() -> None:
    with pytest.raises(ChunkingError, match="stream identity mismatch"):
        chunk_document(
            ParsedDocument("doc-1", "HWP", "abc",
                           (TextBoundary("section", 0, 0, 3, stream="Contents/section0.xml"),))
        )


def test_an_hwpx_boundary_must_be_a_section_not_a_page() -> None:
    with pytest.raises(ChunkingError, match="HWPX boundary must be a section"):
        chunk_document(ParsedDocument("doc-1", "HWPX", "abc", (TextBoundary("page", 1, 0, 3),)))


def test_hwpx_section_identities_start_at_zero() -> None:
    with pytest.raises(ChunkingError, match="invalid boundary identity"):
        chunk_document(
            ParsedDocument("doc-1", "HWPX", "abc",
                           (TextBoundary("section", -1, 0, 3, stream="Contents/section-1.xml"),))
        )


def test_an_unsupported_source_type_is_refused() -> None:
    with pytest.raises(ChunkingError, match="not HTML"):
        chunk_document(ParsedDocument("doc-1", "HTML", "abc", ()))


def test_production_chunking_equals_the_frozen_c0_payload() -> None:
    """Characterization against the M1 C0 artifact, over all seven documents."""
    report = m1_baseline.load_parse_report()
    frozen = m1_baseline.load_c0_chunks()
    assert len(frozen) == 159, "the frozen C0 payload changed; do not update it to pass"

    produced = []
    for document in sorted(report["documents"], key=lambda d: d["document_id"]):
        assert document["parse_status"] == "SUCCESS"
        text = m1_baseline.load_p0_text(document)
        spans = document["page_boundaries"] or document["section_boundaries"]
        kind = "page" if document["source_type"] == "PDF" else "section"
        boundaries = tuple(
            TextBoundary(
                kind,
                span[kind],
                char_start=span["char_start"],
                char_end=span["char_end"],
                stream=span.get("stream"),
            )
            for span in spans
        )
        produced.extend(
            chunk_document(
                ParsedDocument(
                    document_id=document["document_id"],
                    source_type=document["source_type"],
                    text=text,
                    boundaries=boundaries,
                )
            )
        )

    assert len(produced) == len(frozen)
    for mine, theirs in zip(produced, frozen, strict=True):
        assert mine.chunk_id == theirs["chunk_id"]
        assert mine.document_id == theirs["document_id"]
        assert mine.source_type == theirs["source_type"]
        assert mine.chunk_ordinal == theirs["chunk_ordinal"]
        # C0 calls the field `raw_text`; the service calls it `content` so that
        # a Chunk satisfies `ChunkRef`. The characters are the same.
        assert mine.content == theirs["raw_text"]
        assert len(mine.content) == theirs["character_length"]
        assert mine.boundary_type == theirs["boundary_type"]
        assert mine.boundary_identity == theirs["boundary_identity"]
        assert (mine.char_start, mine.char_end) == (theirs["char_start"], theirs["char_end"])
        assert mine.stream == theirs["provenance"].get("stream")


def test_live_application_parse_then_chunk_equals_the_frozen_c0_payload() -> None:
    """End-to-end single-runtime equivalence (ADR-006).

    Unlike the test above, nothing is replayed from P0's recorded text: every
    raw pilot source is parsed live by the production adapter, whose HWP
    interpreter is the application venv itself (no `hwp_python` injected), and
    the result is chunked and compared with the frozen C0 payload.
    """
    import shutil

    from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
    from dask.knowledge.document import SourceDocument

    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    frozen = m1_baseline.load_c0_chunks()
    assert len(frozen) == 159, "the frozen C0 payload changed; do not update it to pass"

    parser = P0CompatibleParser()
    produced = []
    documents = 0
    for record in sorted(m1_baseline.load_manifest().values(), key=lambda r: r.document_id):
        parsed = parser.parse(
            SourceDocument(
                document_id=record.document_id,
                source_type=record.source_type,
                title=record.title,
                source_name=record.source_attachment_name,
                source_uri=record.source_url,
                content=m1_baseline.raw_source_bytes(record),
            )
        )
        produced.extend(chunk_document(parsed))
        documents += 1
    assert documents == 7

    assert len(produced) == len(frozen)
    for mine, theirs in zip(produced, frozen, strict=True):
        assert mine.chunk_id == theirs["chunk_id"]
        assert mine.content == theirs["raw_text"]
        assert (mine.char_start, mine.char_end) == (theirs["char_start"], theirs["char_end"])
        assert (mine.boundary_type, mine.boundary_identity) == (
            theirs["boundary_type"],
            theirs["boundary_identity"],
        )
