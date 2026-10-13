"""CompositeDocumentParser and the production parser assembly — ADR-012 §3.3.

The composite adds no extraction behaviour, so what matters is (a) that every
document reaches exactly the adapter that owns its `source_type`, untouched, and
(b) that the PDF/HWP result through the composite is the `P0CompatibleParser`
result — compared on the real pilot sources, which skip when `raw/` or the pinned
tools are absent, exactly as the P0 characterization tests do.
"""

from __future__ import annotations

import shutil

import pytest

from dask.composition_root.config import Settings
from dask.composition_root.wiring import build_parser
from dask.infrastructure.parsing.composite import CompositeDocumentParser
from dask.infrastructure.parsing.hwpx import HwpxParser
from dask.infrastructure.parsing.p0_compatible import (
    SUPPORTED_SOURCE_TYPES as P0_SUPPORTED_SOURCE_TYPES,
)
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.infrastructure.parsing.txt import TxtParser
from dask.knowledge.chunking import chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    DocumentParserPort,
    ParsedDocument,
    ParseFailureCode,
)
from tests_app import m1_baseline
from tests_app.test_hwpx_parser import package, section_xml, text_para


class Recording:
    """A parser stub that records what it was given and returns a fixed result."""

    def __init__(self, types: set[str], *, error: Exception | None = None) -> None:
        self.supported_source_types = frozenset(types)
        self.error = error
        self.seen: list[SourceDocument] = []
        self.result = None

    def parse(self, document: SourceDocument) -> ParsedDocument:
        self.seen.append(document)
        if self.error is not None:
            raise self.error
        self.result = ParsedDocument(document.document_id, document.source_type, "x", ())
        return self.result


def source(source_type: str) -> SourceDocument:
    return SourceDocument(
        document_id="d", source_type=source_type, title="t", source_name="n", content=b"c"
    )


# ------------------------------------------------------------ routing


def test_each_document_reaches_only_the_adapter_that_owns_its_type() -> None:
    pdf_hwp, hwpx = Recording({"PDF", "HWP"}), Recording({"HWPX"})
    composite = CompositeDocumentParser([pdf_hwp, hwpx])

    for source_type in ("PDF", "HWP", "HWPX"):
        composite.parse(source(source_type))

    assert [d.source_type for d in pdf_hwp.seen] == ["PDF", "HWP"]
    assert [d.source_type for d in hwpx.seen] == ["HWPX"]


def test_the_document_and_the_result_pass_through_unchanged() -> None:
    owner = Recording({"HWPX"})
    document = source("HWPX")

    parsed = CompositeDocumentParser([owner]).parse(document)

    assert owner.seen == [document] and owner.seen[0] is document
    assert parsed is owner.result


def test_an_adapter_failure_propagates_as_it_is() -> None:
    failure = DocumentParseError(ParseFailureCode.PARSER_EXECUTION_FAILED, "hwpx: broken")
    composite = CompositeDocumentParser([Recording({"HWPX"}, error=failure)])
    with pytest.raises(DocumentParseError) as caught:
        composite.parse(source("HWPX"))
    assert caught.value is failure


def test_supported_types_are_the_union() -> None:
    composite = CompositeDocumentParser([Recording({"PDF", "HWP"}), Recording({"HWPX"})])
    assert composite.supported_source_types == frozenset({"PDF", "HWP", "HWPX"})


def test_a_type_no_adapter_owns_is_an_unsupported_source_type() -> None:
    owner = Recording({"PDF"})
    with pytest.raises(DocumentParseError) as caught:
        CompositeDocumentParser([owner]).parse(source("HTML"))
    assert caught.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE
    assert owner.seen == []


def test_two_adapters_claiming_one_type_is_a_configuration_error() -> None:
    with pytest.raises(ValueError, match="claimed by two parsers"):
        CompositeDocumentParser([Recording({"HWP"}), Recording({"HWP", "HWPX"})])


def test_a_composite_needs_a_parser() -> None:
    with pytest.raises(ValueError):
        CompositeDocumentParser([])


def test_the_composite_is_a_document_parser_port() -> None:
    assert isinstance(CompositeDocumentParser([Recording({"PDF"})]), DocumentParserPort)


# ----------------------------------------------------- production assembly


def test_the_production_parser_supports_pdf_hwp_hwpx_and_txt() -> None:
    parser = build_parser(Settings())
    assert isinstance(parser, DocumentParserPort)
    assert parser.supported_source_types == frozenset({"PDF", "HWP", "HWPX", "TXT"})


def test_p0_support_is_unchanged_by_the_composite() -> None:
    # ADR-012 §3.3: the P0-compatible adapter was not widened.
    assert P0_SUPPORTED_SOURCE_TYPES == frozenset({"PDF", "HWP"})
    assert P0CompatibleParser().supported_source_types == frozenset({"PDF", "HWP"})
    assert HwpxParser().supported_source_types == frozenset({"HWPX"})
    assert TxtParser().supported_source_types == frozenset({"TXT"})


def test_the_production_parser_reads_a_hwpx_package_end_to_end() -> None:
    document = SourceDocument(
        document_id="curriculum-plan-synthetic",
        source_type="HWPX",
        title="t",
        source_name="n.hwpx",
        content=package([section_xml(text_para("학업성취율 40% 이상"))]),
    )

    parsed = build_parser(Settings()).parse(document)
    chunks = chunk_document(parsed)

    assert parsed.text == "학업성취율 40% 이상"
    assert [c.content for c in chunks] == ["학업성취율 40% 이상"]
    assert chunks[0].stream == "Contents/section0.xml"


def test_the_production_parser_still_rejects_html() -> None:
    with pytest.raises(DocumentParseError) as caught:
        build_parser(Settings()).parse(source("HTML"))
    assert caught.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE


# ------------------------------------- PDF/HWP: composite == P0 on real bytes


def pilot_document(record: m1_baseline.ManifestRecord) -> SourceDocument:
    return SourceDocument(
        document_id=record.document_id,
        source_type=record.source_type,
        title=record.title,
        source_name=record.source_attachment_name,
        source_uri=record.source_url,
        content=m1_baseline.raw_source_bytes(record),
    )


def test_pdf_and_hwp_parsing_and_chunking_are_identical_through_the_composite() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    records = [
        r for r in m1_baseline.load_manifest().values() if r.source_type in ("PDF", "HWP")
    ]
    assert len(records) == 7  # the Pilot's six PDFs and one HWP

    direct, composite = P0CompatibleParser(), build_parser(Settings())
    for record in records:
        document = pilot_document(record)
        expected, actual = direct.parse(document), composite.parse(document)
        assert actual == expected, record.document_id
        assert chunk_document(actual) == chunk_document(expected), record.document_id
