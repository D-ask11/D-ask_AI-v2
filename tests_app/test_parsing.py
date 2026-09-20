"""P0-compatible parser — contract, traceability and failure behaviour.

Split deliberately into two kinds of test:

  - contract tests, which run anywhere;
  - characterization tests against the frozen M1 `P0` report, which need the
    real extraction tools and the git-ignored `raw/` sources and skip without
    them.

The characterization test is the one that matters: it re-parses the real pilot
documents through the production adapter and compares the result against P0's
recorded SHA-256, character count and boundary table. It never rewrites the
frozen report.
"""

from __future__ import annotations

import hashlib
import shutil
import time

import pytest

from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.parsing.p0_compatible import (
    P0_PDFTOTEXT_VERSION,
    P0_PYHWP_VERSION,
    P0CompatibleParser,
    SUPPORTED_SOURCE_TYPES,
)
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import DocumentParseError, ParseFailureCode
from tests_app import m1_baseline

P0_VENV_PYTHON = m1_baseline.ROOT / ".venv-p0/bin/python"


def document(record: m1_baseline.ManifestRecord) -> SourceDocument:
    return SourceDocument(
        document_id=record.document_id,
        source_type=record.source_type,
        title=record.title,
        source_name=record.source_attachment_name,
        source_uri=record.source_url,
        content=m1_baseline.raw_source_bytes(record),
    )


def parser() -> P0CompatibleParser:
    return P0CompatibleParser(
        hwp_python=str(P0_VENV_PYTHON) if P0_VENV_PYTHON.is_file() else None
    )


def test_supported_types_are_exactly_the_p0_baseline() -> None:
    # HTML and HWPX are valid corpus source types that this baseline cannot
    # extract. Corpus membership is not parser support (AGENTS.md §6).
    assert SUPPORTED_SOURCE_TYPES == frozenset({"PDF", "HWP"})
    assert parser().supported_source_types == SUPPORTED_SOURCE_TYPES


def test_the_frozen_tool_versions_match_the_recorded_control() -> None:
    config = m1_baseline.stage2_control_config("parser")["config"]
    assert config["PDF"]["version"] == P0_PDFTOTEXT_VERSION
    assert config["HWP"]["version"] == P0_PYHWP_VERSION
    assert config["PDF"]["arguments"] == ["-layout"]
    assert config["normalization"] == "none"
    assert config["table_reconstruction"] is False


def test_an_unsupported_source_type_is_a_parser_system_failure() -> None:
    unsupported = SourceDocument(
        document_id="d", source_type="HWPX", title="t", source_name="n", content=b"x"
    )
    with pytest.raises(DocumentParseError) as caught:
        parser().parse(unsupported)
    assert caught.value.code is ParseFailureCode.UNSUPPORTED_SOURCE_TYPE
    # §31: a parse failure is a System Failure attributed to the parser, and is
    # never an INSUFFICIENT_EVIDENCE domain result.
    assert isinstance(caught.value, SystemFailure)
    assert caught.value.component is FailedComponent.PARSER


def test_unreadable_bytes_fail_as_parser_execution_failed() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    broken = SourceDocument(
        document_id="d", source_type="PDF", title="t", source_name="n",
        content=b"this is not a PDF",
    )
    with pytest.raises(DocumentParseError) as caught:
        parser().parse(broken)
    assert caught.value.code is ParseFailureCode.PARSER_EXECUTION_FAILED
    assert caught.value.component is FailedComponent.PARSER


def test_a_mismatched_tool_version_is_refused() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    strict = P0CompatibleParser(expected_pdftotext_version="0.0.0-not-installed")
    records = m1_baseline.load_manifest()
    pdf = next(r for r in records.values() if r.source_type == "PDF")
    with pytest.raises(DocumentParseError, match="requires pdftotext"):
        strict.parse(document(pdf))


def test_pdf_parsing_reproduces_the_frozen_p0_output() -> None:
    """Characterization: real bytes in, P0's recorded text and pages out."""
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records = m1_baseline.load_manifest()
    report = {d["document_id"]: d for d in m1_baseline.load_parse_report()["documents"]}
    checked = 0
    for record in records.values():
        if record.source_type != "PDF":
            continue
        expected = report[record.document_id]
        parsed = parser().parse(document(record))
        payload = parsed.text.encode("utf-8")
        assert hashlib.sha256(payload).hexdigest() == expected["text"]["sha256"]
        assert len(parsed.text) == expected["text"]["characters"]
        assert [
            (b.identity, b.char_start, b.char_end) for b in parsed.boundaries
        ] == [(p["page"], p["char_start"], p["char_end"]) for p in expected["page_boundaries"]]
        # P0 refuses to invent an HWP page; a PDF page is read out of the form
        # feed the tool emitted, so identities are 1-based and contiguous.
        assert [b.identity for b in parsed.boundaries] == list(
            range(1, len(parsed.boundaries) + 1)
        )
        assert all(b.stream is None for b in parsed.boundaries)
        checked += 1
    assert checked == 6


def test_hwp_parsing_reproduces_the_frozen_p0_output() -> None:
    if not P0_VENV_PYTHON.is_file():
        pytest.skip("the pinned pyhwp interpreter (.venv-p0) is not present")
    records = m1_baseline.load_manifest()
    report = {d["document_id"]: d for d in m1_baseline.load_parse_report()["documents"]}
    checked = 0
    for record in records.values():
        if record.source_type != "HWP":
            continue
        expected = report[record.document_id]
        parsed = parser().parse(document(record))
        payload = parsed.text.encode("utf-8")
        assert hashlib.sha256(payload).hexdigest() == expected["text"]["sha256"]
        assert [
            (b.identity, b.char_start, b.char_end, b.stream) for b in parsed.boundaries
        ] == [
            (s["section"], s["char_start"], s["char_end"], s["stream"])
            for s in expected["section_boundaries"]
        ]
        # HWP physical pages are not observable in the ParaText stream.
        assert all(b.boundary_type == "section" for b in parsed.boundaries)
        checked += 1
    assert checked == 1


def test_parsing_is_deterministic() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records = m1_baseline.load_manifest()
    record = next(r for r in records.values() if r.source_type == "PDF")
    source = document(record)
    first, second = parser().parse(source), parser().parse(source)
    assert first == second


def test_a_parser_that_hangs_is_bounded_and_reported_as_a_timeout() -> None:
    """NFR-R02: an external call cannot occupy the request indefinitely."""
    slow = P0CompatibleParser(
        pdftotext=str(m1_baseline.ROOT / "tests_app/_slow_pdftotext.sh"),
        expected_pdftotext_version=None,
        timeout_seconds=0.5,
    )
    started = time.monotonic()
    with pytest.raises(DocumentParseError) as caught:
        slow.parse(
            SourceDocument(document_id="d", source_type="PDF", title="t",
                           source_name="n", content=b"%PDF-1.4")
        )
    elapsed = time.monotonic() - started
    # A timeout is its own code: a tool that hung is not a tool that ran and
    # failed, and only the former is worth retrying against a smaller input.
    assert caught.value.code is ParseFailureCode.PARSER_TIMEOUT
    assert caught.value.component is FailedComponent.PARSER
    assert elapsed < 20, f"the wait was not bounded ({elapsed:.1f}s)"


@pytest.mark.parametrize(
    "value",
    [0, -1, -0.5, None, float("nan"), float("inf"), float("-inf"), True, "30"],
    ids=["zero", "negative", "negative-float", "none", "nan", "inf", "-inf", "bool", "string"],
)
def test_only_a_finite_positive_timeout_is_accepted(value) -> None:
    """NFR-R02: there must be no way to configure an unbounded wait.

    `None` and infinity would make the subprocess wait forever; NaN and
    infinity additionally reach `subprocess.run`, which raises
    ValueError/OverflowError converting them — an unattributed crash instead
    of a bounded parse.
    """
    with pytest.raises(ValueError, match="finite positive number"):
        P0CompatibleParser(timeout_seconds=value)


def test_a_finite_positive_timeout_is_accepted() -> None:
    assert P0CompatibleParser(timeout_seconds=30).parse is not None
    assert P0CompatibleParser(timeout_seconds=0.25).parse is not None


def test_hwp_boundaries_preserve_the_p0_paragraph_count() -> None:
    """P0 records a paragraph count per section; the service keeps it."""
    if not P0_VENV_PYTHON.is_file():
        pytest.skip("the pinned pyhwp interpreter (.venv-p0) is not present")
    records = m1_baseline.load_manifest()
    report = {d["document_id"]: d for d in m1_baseline.load_parse_report()["documents"]}
    checked = 0
    for record in records.values():
        if record.source_type != "HWP":
            continue
        expected = report[record.document_id]
        parsed = parser().parse(document(record))
        assert [b.paragraph_count for b in parsed.boundaries] == [
            s["paragraph_count"] for s in expected["section_boundaries"]
        ]
        checked += 1
    assert checked == 1


def test_pdf_pages_carry_no_paragraph_count() -> None:
    # P0 records none for a PDF page, so inventing one would be a fabricated
    # observation rather than a preserved one.
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    records = m1_baseline.load_manifest()
    record = next(r for r in records.values() if r.source_type == "PDF")
    parsed = parser().parse(document(record))
    assert all(b.paragraph_count is None for b in parsed.boundaries)
