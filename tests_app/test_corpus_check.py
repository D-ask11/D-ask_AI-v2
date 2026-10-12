"""Corpus pre-switch check: production parser + C0 chunker over a whole package.

The check answers one question the M-series validator cannot — "will the service
be able to index every document of this package?" — without an embedding model,
a GPU or a provider. These tests hold it to that contract:

  - the `pilot-v0.1` documents all pass, with the frozen C0 chunk counts;
  - unreadable PDF/HWP, unsupported formats and zero-chunk results fail, each
    with its cause, and one failure never hides another document;
  - raw-byte integrity is judged first, and nothing is parsed when it fails;
  - nothing heavy is imported by the command.

Real-tool tests skip when the tool or the git-ignored raw sources are absent;
the deterministic ones (fake parser, unsupported types) always run.
"""

from __future__ import annotations

import collections
import hashlib
import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from dask.composition_root.corpus_check import check_corpus, check_documents
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    ParseFailureCode,
    ParsedDocument,
    TextBoundary,
)
from tests_app import m1_baseline

SCRIPT = m1_baseline.ROOT / "scripts/deploy/corpus_check.py"
SPEC = importlib.util.spec_from_file_location("dask_deploy_corpus_check", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
corpus_check_cli = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = corpus_check_cli
SPEC.loader.exec_module(corpus_check_cli)

# A structurally valid PDF whose one page has no text: pdftotext succeeds and
# emits only a form feed, so the failure is EMPTY_OUTPUT rather than a tool error.
BLANK_PDF = (
    b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n"
    b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n"
    b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] >>\nendobj\n"
    b"xref\n0 4\n0000000000 65535 f \n0000000009 00000 n \n"
    b"0000000058 00000 n \n0000000115 00000 n \n"
    b"trailer\n<< /Size 4 /Root 1 0 R >>\nstartxref\n186\n%%EOF\n"
)
TRUNCATED_PDF = b"%PDF-1.4\nthis is not a pdf body\n"
NOT_AN_HWP = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64

SUFFIX = {"PDF": ".pdf", "HWP": ".hwp", "HWPX": ".hwpx", "HTML": ".html"}

needs_pdftotext = pytest.mark.skipif(
    shutil.which("pdftotext") is None, reason="pdftotext is not installed"
)
needs_pyhwp = pytest.mark.skipif(
    not m1_baseline.PYHWP_INSTALLED, reason=m1_baseline.PYHWP_SKIP_REASON
)


def write_package(root: Path, entries: list[tuple[str, str, bytes]]) -> Path:
    """A canonical-valid package: (document_id, source_type, bytes) → manifest path.

    Each id's topic is the id minus its last segment, so ids that differ in that
    prefix are different topics and need no temporal anchor (M7).
    """
    (root / "raw").mkdir(parents=True)
    lines = []
    for document_id, source_type, content in entries:
        name = document_id + SUFFIX[source_type]
        (root / "raw" / name).write_bytes(content)
        lines.append(
            json.dumps(
                {
                    "document_id": document_id,
                    "topic_slug": document_id.rsplit("-", 1)[0],
                    "title": f"{document_id} 제목",
                    "source_type": source_type,
                    "source_url": f"https://example.test/{document_id}",
                    "source_attachment_name": name,
                    "published_at": "2026-01-01",
                    "target_academic_year": 2026,
                    "local_path": f"raw/{name}",
                    "sha256": hashlib.sha256(content).hexdigest(),
                    "size_bytes": len(content),
                    "supersedes": None,
                },
                ensure_ascii=False,
            )
        )
    manifest = root / "manifest.jsonl"
    manifest.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return manifest


def source(document_id: str, source_type: str = "PDF") -> SourceDocument:
    return SourceDocument(
        document_id=document_id,
        source_type=source_type,
        title="t",
        source_name=document_id + SUFFIX[source_type],
        content=b"x",
    )


class ScriptedParser:
    """Deterministic stand-in for the parser port; records what it was asked."""

    supported_source_types = frozenset({"PDF", "HWP"})

    def __init__(self, behaviour: dict[str, object]) -> None:
        self.behaviour = behaviour
        self.parsed: list[str] = []

    def parse(self, document: SourceDocument) -> ParsedDocument:
        self.parsed.append(document.document_id)
        outcome = self.behaviour[document.document_id]
        if isinstance(outcome, BaseException):
            raise outcome
        assert isinstance(outcome, ParsedDocument)
        return outcome


def parsed(document_id: str, text: str, spans: list[tuple[int, int]]) -> ParsedDocument:
    return ParsedDocument(
        document_id=document_id,
        source_type="PDF",
        text=text,
        boundaries=tuple(
            TextBoundary("page", number, char_start=start, char_end=end)
            for number, (start, end) in enumerate(spans, 1)
        ),
    )


# ------------------------------------------------------------ pilot regression


def test_every_pilot_document_passes_with_the_frozen_c0_chunk_counts() -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    for record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(record)  # skips when raw/ was not fetched

    report = check_corpus(m1_baseline.MANIFEST_PATH, P0CompatibleParser())

    assert report.integrity_error is None
    assert report.passed
    assert [check.failure for check in report.documents] == [None] * 7
    frozen = collections.Counter(c["document_id"] for c in m1_baseline.load_c0_chunks())
    assert {c.document_id: c.chunk_count for c in report.documents} == dict(frozen)
    assert report.chunk_count == 159
    assert all(check.boundary_count >= 1 for check in report.documents)


def test_pilot_corpus_through_the_command_is_ready(capsys) -> None:
    if shutil.which("pdftotext") is None:
        pytest.skip("pdftotext is not installed")
    if not m1_baseline.PYHWP_INSTALLED:
        pytest.skip(m1_baseline.PYHWP_SKIP_REASON)
    for record in m1_baseline.load_manifest().values():
        m1_baseline.raw_source_bytes(record)

    code = corpus_check_cli.main(["--manifest", str(m1_baseline.MANIFEST_PATH)], {})

    output = capsys.readouterr().out
    assert code == 0
    assert output.count("[PASS]") == 7 and "[FAIL]" not in output
    assert "documents 7/7 passed; chunks=159" in output
    assert output.rstrip().endswith("CORPUS READY")


# --------------------------------------------------- real-tool failure causes


@needs_pdftotext
def test_a_pdf_pdftotext_cannot_read_fails_with_its_cause(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [("bad-pdf", "PDF", TRUNCATED_PDF)])

    report = check_corpus(manifest, P0CompatibleParser())

    (check,) = report.documents
    assert not check.passed and not report.passed
    assert check.chunk_count == 0
    assert check.failure is not None and check.failure.startswith(
        (
            f"{ParseFailureCode.PARSER_EXECUTION_FAILED}:",
            f"{ParseFailureCode.EMPTY_OUTPUT}:",
        )
    )


@needs_pdftotext
def test_a_pdf_with_no_extractable_text_fails_as_empty_output(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [("blank-pdf", "PDF", BLANK_PDF)])

    report = check_corpus(manifest, P0CompatibleParser())

    (check,) = report.documents
    assert not report.passed
    assert check.failure is not None
    assert check.failure.startswith(f"{ParseFailureCode.EMPTY_OUTPUT}:")


@needs_pyhwp
def test_an_hwp_pyhwp_cannot_read_fails_with_its_cause(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [("bad-hwp", "HWP", NOT_AN_HWP)])

    report = check_corpus(manifest, P0CompatibleParser())

    (check,) = report.documents
    assert not report.passed and not check.passed
    assert check.failure is not None and check.failure.startswith(
        f"{ParseFailureCode.PARSER_EXECUTION_FAILED}:"
    )


@pytest.mark.parametrize("source_type", ["HWPX", "HTML"])
def test_a_valid_corpus_format_the_parser_does_not_support_fails(
    tmp_path: Path, source_type: str
) -> None:
    # Valid corpus membership (M3), but not indexable by the P0-compatible adapter
    # alone: reported, not skipped. The production parser also reads HWPX
    # (ADR-012) — see the tests below — but `P0CompatibleParser` was not widened.
    manifest = write_package(tmp_path / "pkg", [(f"doc-{source_type.lower()}", source_type, b"x")])

    report = check_corpus(manifest, P0CompatibleParser())

    assert report.integrity_error is None
    (check,) = report.documents
    assert not report.passed
    assert check.failure is not None and check.failure.startswith(
        f"{ParseFailureCode.UNSUPPORTED_SOURCE_TYPE}:"
    )
    assert source_type in check.failure


# ------------------------------------------- HWPX through the production parser


def synthetic_hwpx(characters: int) -> bytes:
    from tests_app.test_hwpx_parser import package, section_xml, text_para

    return package([section_xml(text_para("가" * characters))])


def test_an_hwpx_document_is_indexable_through_the_production_parser(tmp_path: Path) -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_parser

    manifest = write_package(tmp_path / "pkg", [("doc-hwpx", "HWPX", synthetic_hwpx(1700))])

    report = check_corpus(manifest, build_parser(Settings()))

    assert report.integrity_error is None and report.passed
    (check,) = report.documents
    assert check.failure is None
    # 1700 characters in one section -> ceil(1700 / 800) = 3 C0 chunks.
    assert (check.source_type, check.chunk_count, check.boundary_count) == ("HWPX", 3, 1)


def test_a_corrupt_hwpx_fails_with_the_parsers_own_code(tmp_path: Path) -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_parser

    manifest = write_package(tmp_path / "pkg", [("doc-hwpx", "HWPX", b"PK\x03\x04 not a package")])

    report = check_corpus(manifest, build_parser(Settings()))

    (check,) = report.documents
    assert not report.passed
    assert check.failure is not None and check.failure.startswith(
        f"{ParseFailureCode.PARSER_EXECUTION_FAILED}: hwpx:"
    )


def test_the_production_parser_still_reports_html_as_unsupported(tmp_path: Path) -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_parser

    manifest = write_package(tmp_path / "pkg", [("doc-html", "HTML", b"<html></html>")])

    report = check_corpus(manifest, build_parser(Settings()))

    (check,) = report.documents
    assert not report.passed
    assert check.failure is not None and check.failure.startswith(
        f"{ParseFailureCode.UNSUPPORTED_SOURCE_TYPE}:"
    )


# ----------------------------------------------------- deterministic outcomes


def test_a_parse_with_no_chunk_fails() -> None:
    parser = ScriptedParser(
        {
            # text but no boundary carries any of it
            "no-boundary": parsed("no-boundary", "텍스트는 있다", []),
            # boundaries exist but every one is empty
            "empty-page": parsed("empty-page", "abc", [(0, 0), (3, 3)]),
        }
    )

    checks = check_documents([source("no-boundary"), source("empty-page")], parser)

    assert [c.passed for c in checks] == [False, False]
    assert all(c.failure and c.failure.startswith("NO_CHUNKS:") for c in checks)
    assert all(c.chunk_count == 0 for c in checks)


def test_chunk_and_boundary_counts_are_reported_for_a_passing_document() -> None:
    # 1700 characters in one page → ceil(1700 / 800) = 3 C0 chunks.
    parser = ScriptedParser({"ok-doc": parsed("ok-doc", "가" * 1700, [(0, 1700)])})

    (check,) = check_documents([source("ok-doc")], parser)

    assert check.passed and check.failure is None
    assert (check.chunk_count, check.boundary_count) == (3, 1)


def test_every_document_is_reported_and_one_failure_does_not_hide_another() -> None:
    parser = ScriptedParser(
        {
            "good-one": parsed("good-one", "가" * 10, [(0, 10)]),
            "timeout-doc": DocumentParseError(ParseFailureCode.PARSER_TIMEOUT, "exceeded 120s"),
            "fault-doc": RuntimeError("parser blew up"),
            "good-two": parsed("good-two", "나" * 900, [(0, 900)]),
        }
    )
    documents = [source(name) for name in parser.behaviour]

    checks = check_documents(documents, parser)

    assert parser.parsed == list(parser.behaviour)  # nothing short-circuited
    by_id = {c.document_id: c for c in checks}
    assert by_id["good-one"].passed and by_id["good-two"].chunk_count == 2
    assert by_id["timeout-doc"].failure == "PARSER_TIMEOUT: exceeded 120s"
    assert by_id["fault-doc"].failure == "UNEXPECTED RuntimeError: parser blew up"


def test_a_multi_line_tool_error_is_one_report_line() -> None:
    parser = ScriptedParser(
        {
            "tool-doc": DocumentParseError(
                ParseFailureCode.PARSER_EXECUTION_FAILED,
                "hwp5proc ls: exit 1: Traceback (most recent call last):\n  File \"x\", line 1\nValueError: bad",
            )
        }
    )

    (check,) = check_documents([source("tool-doc")], parser)

    assert check.failure is not None and "\n" not in check.failure
    assert check.failure.startswith("PARSER_EXECUTION_FAILED: hwp5proc ls: exit 1: Traceback")
    assert check.failure.endswith('File "x", line 1 ValueError: bad')


def test_integrity_is_checked_first_and_nothing_is_parsed_when_it_fails(
    tmp_path: Path,
) -> None:
    manifest = write_package(tmp_path / "pkg", [("ok-doc", "PDF", b"original")])
    (manifest.parent / "raw" / "ok-doc.pdf").write_bytes(b"tampered")  # same size
    parser = ScriptedParser({})  # any parse() call would KeyError

    report = check_corpus(manifest, parser)

    assert not report.passed
    assert report.integrity_error is not None and "SHA-256 mismatch" in report.integrity_error
    assert report.documents == () and parser.parsed == []


def test_an_unregistered_raw_file_is_an_integrity_failure(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [("ok-doc", "PDF", b"x")])
    (manifest.parent / "raw" / "stray.pdf").write_bytes(b"y")

    report = check_corpus(manifest, ScriptedParser({}))

    assert report.integrity_error is not None and "unregistered raw source" in report.integrity_error


def test_a_missing_manifest_is_an_integrity_failure(tmp_path: Path) -> None:
    report = check_corpus(tmp_path / "manifest.jsonl", ScriptedParser({}))

    assert not report.passed and report.integrity_error is not None


# ------------------------------------------------------------------ command


def test_command_reports_each_failure_and_exits_nonzero(tmp_path: Path, capsys) -> None:
    manifest = write_package(
        tmp_path / "pkg", [("html-doc", "HTML", b"<html></html>"), ("hwpx-doc", "HWPX", b"PK")]
    )

    code = corpus_check_cli.main(["--manifest", str(manifest)], {})

    out = capsys.readouterr().out
    assert code == 1
    assert "[FAIL] html-doc (HTML): UNSUPPORTED_SOURCE_TYPE" in out
    # HWPX is read by the production parser since ADR-012, so a two-byte "package"
    # fails as a parser failure of its own, not as an unsupported type.
    assert "[FAIL] hwpx-doc (HWPX): PARSER_EXECUTION_FAILED: hwpx:" in out
    assert "documents 0/2 passed; chunks=0" in out
    assert out.rstrip().endswith("CORPUS NOT READY")


def test_command_stops_at_integrity_and_says_nothing_was_parsed(
    tmp_path: Path, capsys
) -> None:
    manifest = write_package(tmp_path / "pkg", [("ok-doc", "PDF", b"original")])
    (manifest.parent / "raw" / "ok-doc.pdf").write_bytes(b"tampered")

    code = corpus_check_cli.main(["--manifest", str(manifest)], {})

    out = capsys.readouterr().out
    assert code == 1
    assert "[FAIL] corpus integrity:" in out and "no document was parsed" in out
    assert "[PASS]" not in out and out.rstrip().endswith("CORPUS NOT READY")


def test_command_reads_the_manifest_path_the_service_reads(tmp_path: Path, capsys) -> None:
    manifest = write_package(tmp_path / "pkg", [("hwpx-doc", "HWPX", b"PK")])

    code = corpus_check_cli.main([], {"DASK_CORPUS_MANIFEST_PATH": str(manifest)})

    assert code == 1 and "hwpx-doc" in capsys.readouterr().out


def test_command_without_a_manifest_fails_closed(capsys) -> None:
    assert corpus_check_cli.main([], {}) == 1
    assert "DASK_CORPUS_MANIFEST_PATH" in capsys.readouterr().out


def test_command_rejects_invalid_parser_settings(tmp_path: Path, capsys) -> None:
    manifest = write_package(tmp_path / "pkg", [("hwpx-doc", "HWPX", b"PK")])

    code = corpus_check_cli.main(
        ["--manifest", str(manifest)], {"DASK_PARSE_TIMEOUT_SECONDS": "0"}
    )

    assert code == 1 and "[FAIL] settings:" in capsys.readouterr().out


def test_command_loads_no_embedding_model_gpu_runtime_or_provider(tmp_path: Path) -> None:
    manifest = write_package(tmp_path / "pkg", [("hwpx-doc", "HWPX", b"PK")])
    program = (
        "import importlib.util, sys\n"
        f"spec = importlib.util.spec_from_file_location('cc', {str(SCRIPT)!r})\n"
        "module = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(module)\n"
        f"code = module.main(['--manifest', {str(manifest)!r}], {{}})\n"
        "heavy = ('torch', 'transformers', 'huggingface_hub', 'openai', 'dask.infrastructure.embedding.transformers_adapter')\n"
        "print('HEAVY=' + ','.join(name for name in heavy if name in sys.modules))\n"
        "raise SystemExit(code)\n"
    )

    completed = subprocess.run(
        [sys.executable, "-B", "-c", program],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )

    assert completed.returncode == 1, completed.stderr
    assert "HEAVY=" in completed.stdout.splitlines()


# ---------------------------------------------- active-only policy (ADR-009)

from tests_app.test_active_selection import rec, write_package as write_chain_package  # noqa: E402

ON = {"DASK_CORPUS_ACTIVE_ONLY": "true"}


def chain_package(tmp_path: Path, *, fork: bool = False) -> Path:
    records = [
        rec("memo-a", "2026-01-01"),
        rec("memo-b", "2026-02-01", "memo-a"),
        rec("solo-a", None),
    ]
    if fork:
        records.append(rec("memo-c", "2026-03-01", "memo-a"))
    return write_chain_package(tmp_path / "pkg", records)


def good(document_id: str, characters: int = 10) -> ParsedDocument:
    return parsed(document_id, "가" * characters, [(0, characters)])


def run_cli(monkeypatch, manifest: Path, behaviour: dict, environ: dict) -> tuple[int, ScriptedParser]:
    scripted = ScriptedParser(behaviour)
    monkeypatch.setattr(corpus_check_cli, "build_parser", lambda _settings: scripted)
    return corpus_check_cli.main(["--manifest", str(manifest)], environ), scripted


def test_policy_on_reports_every_document_as_active_or_inactive_with_counts(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path)

    code, scripted = run_cli(
        monkeypatch, manifest,
        {"memo-a": good("memo-a", 900), "memo-b": good("memo-b", 10), "solo-a": good("solo-a", 1700)},
        ON,
    )

    out = capsys.readouterr().out.splitlines()
    assert code == 0
    assert scripted.parsed == ["memo-a", "memo-b", "solo-a"]  # every manifest document
    assert "[PASS] memo-a (PDF) INACTIVE (superseded by memo-b): chunks=2 boundaries=1" in out
    assert "[PASS] memo-b (PDF) ACTIVE: chunks=1 boundaries=1" in out
    assert "[PASS] solo-a (PDF) ACTIVE: chunks=3 boundaries=1" in out
    assert "documents total=3 active=2 inactive=1" in out
    assert "chunks total=6 active=4 inactive=2" in out
    assert "active passed 2/2; inactive warnings 0" in out
    assert out[-1] == "CORPUS READY"


def test_policy_on_an_inactive_failure_is_a_warning_that_does_not_block(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path)

    code, _ = run_cli(
        monkeypatch, manifest,
        {
            "memo-a": DocumentParseError(ParseFailureCode.EMPTY_OUTPUT, "scanned"),
            "memo-b": good("memo-b"),
            "solo-a": good("solo-a"),
        },
        ON,
    )

    out = capsys.readouterr().out.splitlines()
    assert code == 0
    assert "[WARN] memo-a (PDF) INACTIVE (superseded by memo-b): EMPTY_OUTPUT: scanned" in out
    assert "active passed 2/2; inactive warnings 1" in out
    assert out[-1] == "CORPUS READY"


def test_policy_on_an_active_failure_blocks_readiness(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path)

    code, _ = run_cli(
        monkeypatch, manifest,
        {
            "memo-a": good("memo-a"),
            "memo-b": DocumentParseError(ParseFailureCode.PARSER_TIMEOUT, "exceeded 120s"),
            "solo-a": good("solo-a"),
        },
        ON,
    )

    out = capsys.readouterr().out.splitlines()
    assert code == 1
    assert "[FAIL] memo-b (PDF) ACTIVE: PARSER_TIMEOUT: exceeded 120s" in out
    assert "active passed 1/2; inactive warnings 0" in out
    assert out[-1] == "CORPUS NOT READY"


def test_policy_on_a_refused_selection_exits_1_and_parses_nothing(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path, fork=True)

    code, scripted = run_cli(monkeypatch, manifest, {}, ON)

    out = capsys.readouterr().out
    assert code == 1 and scripted.parsed == []
    assert "[FAIL] active selection:" in out
    assert "memo-a is superseded by more than one document (memo-b, memo-c)" in out
    assert "no document was parsed" in out and out.rstrip().endswith("CORPUS NOT READY")


def test_policy_on_an_integrity_failure_still_exits_1(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path)
    (manifest.parent / "raw" / "memo-b.pdf").write_bytes(b"tampered!")

    code, scripted = run_cli(monkeypatch, manifest, {}, ON)

    out = capsys.readouterr().out
    assert code == 1 and scripted.parsed == []
    assert "[FAIL] corpus integrity:" in out and "[FAIL] active selection" not in out


def test_policy_off_keeps_the_original_output_and_exit_contract(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    manifest = chain_package(tmp_path, fork=True)  # the policy would refuse this package

    code, _ = run_cli(
        monkeypatch, manifest,
        {
            "memo-a": DocumentParseError(ParseFailureCode.EMPTY_OUTPUT, "scanned"),
            "memo-b": good("memo-b"), "memo-c": good("memo-c"), "solo-a": good("solo-a"),
        },
        {},
    )

    out = capsys.readouterr().out.splitlines()
    assert code == 1  # with the policy off an unreadable document always blocks
    assert "[FAIL] memo-a (PDF): EMPTY_OUTPUT: scanned" in out
    assert "[PASS] memo-b (PDF): chunks=1 boundaries=1" in out
    assert "documents 3/4 passed; chunks=3" in out
    assert not any("ACTIVE" in line or "WARN" in line for line in out)
    assert out[-1] == "CORPUS NOT READY"


def test_library_marks_status_only_under_the_policy(tmp_path: Path) -> None:
    manifest = chain_package(tmp_path)
    behaviour = {"memo-a": good("memo-a"), "memo-b": good("memo-b"), "solo-a": good("solo-a")}

    off = check_corpus(manifest, ScriptedParser(behaviour))
    on = check_corpus(manifest, ScriptedParser(behaviour), active_only=True)

    assert {c.status for c in off.documents} == {None}
    assert {c.document_id: (c.status, c.superseded_by) for c in on.documents} == {
        "memo-a": ("INACTIVE", "memo-b"), "memo-b": ("ACTIVE", None), "solo-a": ("ACTIVE", None),
    }
    assert off.passed and on.passed
