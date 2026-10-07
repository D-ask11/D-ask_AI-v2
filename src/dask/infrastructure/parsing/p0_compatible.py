"""P0-compatible parser adapter — §19 Infrastructure.

Reproduces the observable behaviour of the M1 `P0` baseline as a **provisional
service baseline**. `P0` is a benchmark control and not an adopted production
parser (retrieval-benchmark-plan §5.1); ADR-002 keeps the parser `Proposed`. The M1
implementation under `scripts/` stays frozen: it is not imported, not moved and
not modified, and this adapter is an independent implementation of the same
observable contract, held there by the characterization tests in `tests_app`.

Frozen configuration, mirroring the P0 record in the Stage 2 run artifacts:

    PDF   pdftotext 22.02.0 (poppler-utils) with `-layout`, UTF-8; the tool's
          own form feed delimits physical pages, so pages are *read out*, never
          inferred.
    HWP   pyhwp 0.1b15 `hwp5proc models --json` over `BodyText/Section{n}`; the
          string chunks of every `ParaText` record in record order, joined by
          newline, sections joined by newline.

    normalization          none
    table_reconstruction   false

Two deliberate omissions relative to P0:

  - P0 extracts every document twice and reports `repeat_identical`. That is a
    benchmark determinism *observation*; doubling every parse at request time
    would buy the service nothing, so it is not carried over.
  - P0 verifies each source against the corpus manifest's recorded size and
    SHA-256. That is corpus-membership verification owned by
    corpus-manifest-spec; a `SourceDocument` carries its own bytes.

Timeouts are this adapter's own addition, not a P0 behaviour. P0 runs as an
offline batch with nobody waiting, so an unbounded `subprocess.run` costs it
nothing; NFR-R02 requires that a request cannot occupy resources on an
unbounded external wait. A timeout is reported as its own failure code so it
stays distinguishable from a tool that ran and failed, and the timeout value is
configuration — NFR-R02 defers the actual number to benchmark evidence.

`hwp5proc` has no `__main__` guard and pyhwp ships no wheel, so — exactly as in
P0 — the console entry point is invoked in a child process through whichever
interpreter owns the pinned pyhwp install. The interpreter is injectable; the
production default is the running one (`sys.executable`), because the
application release venv installs pyhwp itself (ADR-006 single runtime). The
frozen evaluation runners still inject their historical CPython 3.10 `.venv-p0`.
"""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)

__all__ = [
    "DEFAULT_PARSE_TIMEOUT_SECONDS",
    "P0_PDFTOTEXT_VERSION",
    "P0_PYHWP_VERSION",
    "P0CompatibleParser",
    "SUPPORTED_SOURCE_TYPES",
]

P0_PDFTOTEXT_VERSION = "22.02.0"
P0_PYHWP_VERSION = "0.1b15"

# A provisional ceiling, not a measured budget. NFR-R02 defers the real value
# to benchmark evidence; this exists so the wait is bounded at all. The largest
# pilot document parses in well under a second.
DEFAULT_PARSE_TIMEOUT_SECONDS = 120.0

PDFTOTEXT_ARGUMENTS = ("-layout",)
PAGE_SEPARATOR = "\f"
PARAGRAPH_SEPARATOR = "\n"
HWP_SECTION_STREAM = "BodyText/Section{index}"

# P0 supports exactly these two. HTML and HWPX are valid corpus `source_type`
# values (corpus-manifest-spec) that this baseline cannot extract; corpus
# membership and parser support are distinct (AGENTS.md §6).
SUPPORTED_SOURCE_TYPES = frozenset({"PDF", "HWP"})

_SUFFIX_BY_SOURCE_TYPE = {"PDF": ".pdf", "HWP": ".hwp"}

_HWP5PROC_ENTRY = "from hwp5.hwp5proc import main; raise SystemExit(main())"
_PYHWP_VERSION_PROBE = "import importlib.metadata as m; print(m.version('pyhwp'))"
_PDFTOTEXT_VERSION_PATTERN = re.compile(r"^pdftotext version (\S+)", re.MULTILINE)


def _fail(code: ParseFailureCode, detail: str) -> DocumentParseError:
    return DocumentParseError(code, detail)


class P0CompatibleParser:
    """A `DocumentParserPort` over the frozen P0 extraction tools.

    `timeout_seconds` is required to be finite and positive; there is no way to
    ask for an unbounded wait (NFR-R02).

    `expected_pdftotext_version` / `expected_pyhwp_version` default to the
    frozen P0 versions and are asserted once, lazily, before the first parse of
    that type. Running a *differently versioned* tool would produce text that is
    no longer P0-comparable while still being labelled P0-compatible, so the
    mismatch is a failure rather than a warning. Passing `None` disables the
    check for an environment that has consciously accepted the difference.
    """

    def __init__(
        self,
        *,
        pdftotext: str = "pdftotext",
        hwp_python: str | None = None,
        expected_pdftotext_version: str | None = P0_PDFTOTEXT_VERSION,
        expected_pyhwp_version: str | None = P0_PYHWP_VERSION,
        timeout_seconds: float = DEFAULT_PARSE_TIMEOUT_SECONDS,
    ) -> None:
        # No `None`, and no infinity: NFR-R02 requires the wait to be bounded,
        # so there is deliberately no way to configure an unbounded one. NaN
        # and infinity would pass a bare `<= 0` check and then reach
        # `subprocess.run`, which raises ValueError/OverflowError converting
        # them — an unattributed crash instead of a bounded parse.
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool):
            raise ValueError("timeout_seconds must be a finite positive number")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite positive number")
        self._pdftotext = pdftotext
        self._hwp_python = hwp_python or sys.executable
        self._expected_pdftotext_version = expected_pdftotext_version
        self._expected_pyhwp_version = expected_pyhwp_version
        self._timeout_seconds = timeout_seconds
        self._checked: set[str] = set()

    @property
    def supported_source_types(self) -> frozenset[str]:
        return SUPPORTED_SOURCE_TYPES

    # ---------------------------------------------------------------- tooling

    def _run(self, command: list[str], *, detail: str) -> bytes:
        try:
            completed = subprocess.run(
                command, capture_output=True, check=False, timeout=self._timeout_seconds
            )
        except subprocess.TimeoutExpired as exc:
            # The child is already killed by `subprocess.run` on timeout.
            raise _fail(
                ParseFailureCode.PARSER_TIMEOUT,
                f"{detail}: exceeded {self._timeout_seconds}s",
            ) from exc
        except OSError as exc:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED, f"{detail}: {exc}") from exc
        if completed.returncode != 0:
            message = completed.stderr.decode("utf-8", errors="replace").strip()
            raise _fail(
                ParseFailureCode.PARSER_EXECUTION_FAILED,
                f"{detail}: exit {completed.returncode}: {message[:500]}",
            )
        return completed.stdout

    def _probe(self, command: list[str], *, detail: str):
        """Run a version probe under the same bound as a parse."""
        try:
            return subprocess.run(
                command, capture_output=True, check=False, timeout=self._timeout_seconds
            )
        except subprocess.TimeoutExpired as exc:
            raise _fail(
                ParseFailureCode.PARSER_TIMEOUT,
                f"{detail}: exceeded {self._timeout_seconds}s",
            ) from exc
        except OSError as exc:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED, f"{detail}: {exc}") from exc

    @staticmethod
    def _decode(payload: bytes, *, detail: str) -> str:
        try:
            return payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED, f"{detail}: {exc}") from exc

    def _require_pdftotext(self) -> None:
        if "PDF" in self._checked:
            return
        if shutil.which(self._pdftotext) is None:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                        f"pdftotext not found: {self._pdftotext}")
        if self._expected_pdftotext_version is not None:
            # pdftotext prints its banner on stderr and exits non-zero for -v.
            banner = self._probe([self._pdftotext, "-v"], detail="pdftotext -v")
            found = _PDFTOTEXT_VERSION_PATTERN.search(
                (banner.stdout + banner.stderr).decode("utf-8", errors="replace"))
            if found is None:
                raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                            f"cannot determine pdftotext version: {self._pdftotext}")
            if found.group(1) != self._expected_pdftotext_version:
                raise _fail(
                    ParseFailureCode.PARSER_EXECUTION_FAILED,
                    f"P0-compatible parsing requires pdftotext "
                    f"{self._expected_pdftotext_version}, found {found.group(1)}",
                )
        self._checked.add("PDF")

    def _require_pyhwp(self) -> None:
        if "HWP" in self._checked:
            return
        if shutil.which(self._hwp_python) is None and not Path(self._hwp_python).is_file():
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                        f"interpreter not found: {self._hwp_python}")
        probe = self._probe([self._hwp_python, "-c", _PYHWP_VERSION_PROBE],
                            detail="pyhwp version probe")
        found = probe.stdout.decode("utf-8", errors="replace").strip()
        if probe.returncode != 0 or not found:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                        f"pyhwp is not importable from {self._hwp_python}")
        if self._expected_pyhwp_version is not None and found != self._expected_pyhwp_version:
            raise _fail(
                ParseFailureCode.PARSER_EXECUTION_FAILED,
                f"P0-compatible parsing requires pyhwp "
                f"{self._expected_pyhwp_version}, found {found}",
            )
        self._checked.add("HWP")

    # ------------------------------------------------------------ extraction

    def _extract_pdf(self, path: Path) -> tuple[str, list[TextBoundary]]:
        """The tool's own text plus the page boundaries it actually delimits."""
        text = self._decode(
            self._run([self._pdftotext, *PDFTOTEXT_ARGUMENTS, str(path), "-"], detail="pdftotext"),
            detail="pdftotext output",
        )
        boundaries: list[TextBoundary] = []
        start = 0
        while (end := text.find(PAGE_SEPARATOR, start)) != -1:
            boundaries.append(
                TextBoundary("page", len(boundaries) + 1, char_start=start, char_end=end)
            )
            start = end + len(PAGE_SEPARATOR)
        # Text after the last form feed is a page the tool did not terminate.
        if start < len(text):
            boundaries.append(
                TextBoundary("page", len(boundaries) + 1, char_start=start, char_end=len(text))
            )
        return text, boundaries

    def _hwp_sections(self, path: Path) -> list[int]:
        listing = self._decode(
            self._run([self._hwp_python, "-c", _HWP5PROC_ENTRY, "ls", str(path)],
                      detail="hwp5proc ls"),
            detail="hwp5proc ls output",
        )
        indices: list[int] = []
        for line in listing.splitlines():
            stream = line.strip()
            if stream.startswith("BodyText/Section"):
                suffix = stream[len("BodyText/Section"):]
                if not suffix.isdigit():
                    raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                                f"unrecognised BodyText stream: {stream}")
                indices.append(int(suffix))
        if not indices:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED, "no BodyText/Section stream")
        return sorted(indices)

    def _section_paragraphs(self, path: Path, index: int) -> list[str]:
        """The string chunks of every ParaText record of one section, in order."""
        stream = HWP_SECTION_STREAM.format(index=index)
        payload = self._run(
            [self._hwp_python, "-c", _HWP5PROC_ENTRY, "models", "--json", str(path), stream],
            detail=f"hwp5proc models {stream}",
        )
        try:
            records = json.loads(self._decode(payload, detail=f"hwp5proc {stream} output"))
        except json.JSONDecodeError as exc:
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                        f"hwp5proc {stream}: invalid JSON: {exc.msg}") from exc
        if not isinstance(records, list):
            raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                        f"hwp5proc {stream}: expected a list")
        paragraphs: list[str] = []
        for record in records:
            if not isinstance(record, dict) or record.get("type") != "ParaText":
                continue
            chunks = record.get("content", {}).get("chunks")
            if not isinstance(chunks, list):
                raise _fail(ParseFailureCode.PARSER_EXECUTION_FAILED,
                            f"hwp5proc {stream}: ParaText without chunks")
            paragraphs.append("".join(v for _, v in chunks if isinstance(v, str)))
        return paragraphs

    def _extract_hwp(self, path: Path) -> tuple[str, list[TextBoundary]]:
        """The ParaText baseline text and the section identities behind it.

        HWP physical pages are not represented in this stream, so none are
        produced — inventing one would put a page number on a citation that the
        document never had.
        """
        parts: list[str] = []
        boundaries: list[TextBoundary] = []
        start = 0
        for index in self._hwp_sections(path):
            paragraphs = self._section_paragraphs(path, index)
            body = PARAGRAPH_SEPARATOR.join(paragraphs)
            parts.append(body)
            boundaries.append(
                TextBoundary(
                    "section",
                    index,
                    char_start=start,
                    char_end=start + len(body),
                    stream=HWP_SECTION_STREAM.format(index=index),
                    paragraph_count=len(paragraphs),
                )
            )
            start += len(body) + len(PARAGRAPH_SEPARATOR)
        return PARAGRAPH_SEPARATOR.join(parts), boundaries

    # ----------------------------------------------------------------- parse

    def parse(self, document: SourceDocument) -> ParsedDocument:
        if document.source_type not in SUPPORTED_SOURCE_TYPES:
            raise _fail(
                ParseFailureCode.UNSUPPORTED_SOURCE_TYPE,
                f"P0-compatible parsing supports "
                f"{'/'.join(sorted(SUPPORTED_SOURCE_TYPES))}, not {document.source_type}",
            )
        if document.source_type == "PDF":
            self._require_pdftotext()
        else:
            self._require_pyhwp()
        # Both tools address a file on disk; the domain holds bytes, so the
        # content is materialized for the length of the call and removed after.
        suffix = _SUFFIX_BY_SOURCE_TYPE[document.source_type]
        handle, raw_path = tempfile.mkstemp(prefix="dask-parse-", suffix=suffix)
        path = Path(raw_path)
        try:
            with os.fdopen(handle, "wb") as stream:
                stream.write(document.content)
            if document.source_type == "PDF":
                text, boundaries = self._extract_pdf(path)
            else:
                text, boundaries = self._extract_hwp(path)
        finally:
            path.unlink(missing_ok=True)
        if not text.strip():
            raise _fail(ParseFailureCode.EMPTY_OUTPUT, "extraction produced no non-whitespace text")
        return ParsedDocument(
            document_id=document.document_id,
            source_type=document.source_type,
            text=text,
            boundaries=tuple(boundaries),
        )
