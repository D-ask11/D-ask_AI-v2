"""P0 baseline parser: frozen plain-text extraction for the pilot corpus.

`P0`'s existence and role are owned by retrieval-benchmark-plan §4.1/§5; the
actual frozen configuration here is a provisional benchmark control and is not a
production parser adoption (§5.1). Corpus membership and metadata stay owned by
corpus-manifest-spec: this module reads `manifest.jsonl` and never writes
`parse_status` or `benchmark_eligible` back into it (§6.2, §6.3, M8).

Frozen configuration:

    PDF   Poppler ``pdftotext -layout``; the tool's own form feed delimits
          physical pages, so page boundaries are read out, never inferred.
    HWP   pyhwp ``hwp5proc models --json`` over ``BodyText/Section{n}``; the
          string chunks of each ``ParaText`` record in record order, joined by
          newline. This is the ParaText plain-text baseline already verified in
          `evaluation/datasets/golden-v1-review.md`.

The parser does not normalize, repair or reconstruct extracted text, does not
reconstruct tables, and never invents an HWP physical page: `validate()` rejects
a report that carries one. Document eligibility is *not* decided here; this
report only supplies the per-document `parse_status` that the run-level owner
consumes (retrieval-benchmark-plan §4.1).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from jsonschema import Draft202012Validator

from scripts import corpus_tools

ROOT = Path(__file__).resolve().parent.parent

CONTROL_ID = "P0"
IMPLEMENTATION = "scripts.p0_parser:parse_corpus"
IMPLEMENTATION_VERSION = "1"

# Poppler ships as a system package, so the frozen version is asserted at run
# time instead of being resolved by the Python lock file.
PDFTOTEXT_VERSION = "22.02.0"
PDFTOTEXT_ARGUMENTS = ["-layout"]
PYHWP_VERSION = "0.1b15"
HWP_SECTION_STREAM = "BodyText/Section{index}"
PAGE_SEPARATOR = "\f"
PARAGRAPH_SEPARATOR = "\n"

SUPPORTED_TYPES = {"PDF", "HWP"}
FAILURE_CODES = ["SOURCE_MISSING", "SOURCE_INTEGRITY_MISMATCH", "UNSUPPORTED_SOURCE_TYPE",
                 "PARSER_EXECUTION_FAILED", "EMPTY_OUTPUT", "NON_DETERMINISTIC_OUTPUT"]

# `hwp5proc` has no ``__main__`` guard, so the console entry point is called in a
# child process through the interpreter that owns the pinned pyhwp install.
HWP5PROC_ENTRY = "from hwp5.hwp5proc import main; raise SystemExit(main())"
PYHWP_VERSION_PROBE = "import importlib.metadata as m; print(m.version('pyhwp'))"
PDFTOTEXT_VERSION_PATTERN = re.compile(r"^pdftotext version (\S+)", re.MULTILINE)
CORPUS_VERSION_PATTERN = re.compile(r"^corpus_version:[ \t]*(\S+)[ \t]*$", re.MULTILINE)


class ParserError(Exception):
    """A run-level precondition failed; no per-document status is produced."""


class DocumentFailure(Exception):
    """One document could not be parsed. Other documents are unaffected."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code, self.detail = code, detail


def obj(**fields):
    return {"type": "object", "properties": fields, "required": list(fields),
            "additionalProperties": False}


def array(items):
    return {"type": "array", "items": items}


def nullable(value):
    return {"anyOf": [value, {"type": "null"}]}


TEXT = {"type": "string", "minLength": 1}
HASH = {"type": "string", "pattern": "^[0-9a-f]{64}$"}
COUNT = {"type": "integer", "minimum": 0}
POSITIVE = {"type": "integer", "minimum": 1}
BOOL = {"type": "boolean"}
PAGE = obj(page=POSITIVE, char_start=COUNT, char_end=COUNT)
SECTION = obj(section=COUNT, stream=TEXT, char_start=COUNT, char_end=COUNT,
              paragraph_count=COUNT)
DOCUMENT = obj(
    document_id=TEXT,
    source_type={"enum": sorted(corpus_tools.TYPES)},
    source=obj(local_path=TEXT, sha256=HASH, size_bytes=POSITIVE),
    parse_status={"enum": ["SUCCESS", "FAILED"]},
    failure=nullable(obj(code={"enum": FAILURE_CODES}, detail=TEXT)),
    text=nullable(obj(path=TEXT, sha256=HASH, bytes=COUNT, characters=COUNT)),
    repeat_identical=nullable(BOOL),
    page_boundaries=nullable(array(PAGE)),
    page_count=nullable(POSITIVE),
    section_boundaries=nullable(array(SECTION)),
    section_count=nullable(POSITIVE),
)
SCHEMA = obj(
    schema_version={"const": "1"},
    control=obj(control_id={"const": CONTROL_ID}, implementation=TEXT, version=TEXT,
                config={"type": "object"}, config_sha256=HASH),
    source_corpus=obj(corpus_version=TEXT, path=TEXT, sha256=HASH),
    text_output_dir=TEXT,
    documents=array(DOCUMENT),
    summary=obj(document_count=COUNT, success_count=COUNT, failed_count=COUNT,
                deterministic=BOOL),
)


def canonical_bytes(value) -> bytes:
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2,
                       allow_nan=False) + "\n").encode("utf-8")


def parser_config(pdftotext_version: str, pyhwp_version: str) -> dict:
    """The complete set of behaviour-deciding parameters of this baseline."""
    return {
        "PDF": {"tool": "pdftotext", "package": "poppler-utils",
                "version": pdftotext_version, "arguments": list(PDFTOTEXT_ARGUMENTS),
                "page_separator": PAGE_SEPARATOR, "encoding": "utf-8"},
        "HWP": {"tool": "hwp5proc", "package": "pyhwp", "version": pyhwp_version,
                "subcommand": ["models", "--json"], "stream": HWP_SECTION_STREAM,
                "section_enumeration": {
                    "subcommand": ["ls"], "stream_prefix": "BodyText/Section",
                    "selection": "existing streams only", "order": "numeric index ascending"},
                "section_separator": PARAGRAPH_SEPARATOR,
                "extraction": "ParaText.content.chunks string chunks in record order",
                "paragraph_separator": PARAGRAPH_SEPARATOR, "encoding": "utf-8"},
        "normalization": "none",
        "table_reconstruction": False,
    }


def run(command: list[str], *, detail: str) -> bytes:
    try:
        completed = subprocess.run(command, capture_output=True, check=False)
    except OSError as exc:
        raise DocumentFailure("PARSER_EXECUTION_FAILED", f"{detail}: {exc}") from exc
    if completed.returncode != 0:
        message = completed.stderr.decode("utf-8", errors="replace").strip()
        raise DocumentFailure("PARSER_EXECUTION_FAILED",
                              f"{detail}: exit {completed.returncode}: {message[:500]}")
    return completed.stdout


def decode(payload: bytes, *, detail: str) -> str:
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DocumentFailure("PARSER_EXECUTION_FAILED", f"{detail}: {exc}") from exc


def tool_versions(pdftotext: str, hwp_python: str) -> tuple[str, str]:
    """Resolve and assert the frozen tool versions before any document is parsed."""
    if shutil.which(pdftotext) is None:
        raise ParserError(f"pdftotext not found: {pdftotext}")
    # pdftotext reports its version on stderr and exits non-zero for -v.
    banner = subprocess.run([pdftotext, "-v"], capture_output=True, check=False)
    match = PDFTOTEXT_VERSION_PATTERN.search(
        (banner.stdout + banner.stderr).decode("utf-8", errors="replace"))
    if match is None:
        raise ParserError(f"cannot determine pdftotext version: {pdftotext}")
    if match.group(1) != PDFTOTEXT_VERSION:
        raise ParserError(f"P0 requires pdftotext {PDFTOTEXT_VERSION}, found {match.group(1)}")
    if shutil.which(hwp_python) is None and not Path(hwp_python).is_file():
        raise ParserError(f"interpreter not found: {hwp_python}")
    probe = subprocess.run([hwp_python, "-c", PYHWP_VERSION_PROBE],
                           capture_output=True, check=False)
    found = probe.stdout.decode("utf-8", errors="replace").strip()
    if probe.returncode != 0 or not found:
        raise ParserError(f"pyhwp is not importable from {hwp_python}; "
                          "install requirements-p0.lock (see README)")
    if found != PYHWP_VERSION:
        raise ParserError(f"P0 requires pyhwp {PYHWP_VERSION}, found {found}")
    return PDFTOTEXT_VERSION, PYHWP_VERSION


def extract_pdf(path: Path, pdftotext: str) -> tuple[str, list[dict], None]:
    """Return the tool's own text plus the page boundaries it actually delimits."""
    payload = run([pdftotext, *PDFTOTEXT_ARGUMENTS, str(path), "-"],
                  detail="pdftotext")
    text = decode(payload, detail="pdftotext output")
    boundaries, start = [], 0
    while (end := text.find(PAGE_SEPARATOR, start)) != -1:
        boundaries.append(dict(page=len(boundaries) + 1, char_start=start, char_end=end))
        start = end + len(PAGE_SEPARATOR)
    # Text after the last form feed is a page the tool did not terminate.
    if start < len(text):
        boundaries.append(dict(page=len(boundaries) + 1, char_start=start, char_end=len(text)))
    return text, boundaries, None


def hwp_sections(path: Path, hwp_python: str) -> list[int]:
    """List the BodyText section indices the file actually contains."""
    listing = decode(run([hwp_python, "-c", HWP5PROC_ENTRY, "ls", str(path)],
                         detail="hwp5proc ls"), detail="hwp5proc ls output")
    indices = []
    for line in listing.splitlines():
        stream = line.strip()
        if stream.startswith("BodyText/Section"):
            suffix = stream[len("BodyText/Section"):]
            if not suffix.isdigit():
                raise DocumentFailure("PARSER_EXECUTION_FAILED",
                                      f"unrecognised BodyText stream: {stream}")
            indices.append(int(suffix))
    if not indices:
        raise DocumentFailure("PARSER_EXECUTION_FAILED", "no BodyText/Section stream")
    return sorted(indices)


def section_paragraphs(path: Path, hwp_python: str, index: int) -> list[str]:
    """The string chunks of every ParaText record of one section, in record order."""
    stream = HWP_SECTION_STREAM.format(index=index)
    payload = run([hwp_python, "-c", HWP5PROC_ENTRY, "models", "--json", str(path), stream],
                  detail=f"hwp5proc models {stream}")
    try:
        records = json.loads(decode(payload, detail=f"hwp5proc {stream} output"))
    except json.JSONDecodeError as exc:
        raise DocumentFailure("PARSER_EXECUTION_FAILED",
                              f"hwp5proc {stream}: invalid JSON: {exc.msg}") from exc
    if not isinstance(records, list):
        raise DocumentFailure("PARSER_EXECUTION_FAILED", f"hwp5proc {stream}: expected a list")
    paragraphs = []
    for record in records:
        if not isinstance(record, dict) or record.get("type") != "ParaText":
            continue
        chunks = record.get("content", {}).get("chunks")
        if not isinstance(chunks, list):
            raise DocumentFailure("PARSER_EXECUTION_FAILED",
                                  f"hwp5proc {stream}: ParaText without chunks")
        paragraphs.append("".join(value for _, value in chunks if isinstance(value, str)))
    return paragraphs


def extract_hwp(path: Path, hwp_python: str) -> tuple[str, None, list[dict]]:
    """Return the ParaText baseline text and the section identities behind it.

    HWP physical pages are not represented in this stream, so none are produced.
    """
    parts, boundaries, start = [], [], 0
    for index in hwp_sections(path, hwp_python):
        paragraphs = section_paragraphs(path, hwp_python, index)
        body = PARAGRAPH_SEPARATOR.join(paragraphs)
        parts.append(body)
        boundaries.append(dict(section=index, stream=HWP_SECTION_STREAM.format(index=index),
                               char_start=start, char_end=start + len(body),
                               paragraph_count=len(paragraphs)))
        start += len(body) + len(PARAGRAPH_SEPARATOR)
    return PARAGRAPH_SEPARATOR.join(parts), None, boundaries


def extract(record: dict, path: Path, pdftotext: str, hwp_python: str):
    if record["source_type"] == "PDF":
        return extract_pdf(path, pdftotext)
    return extract_hwp(path, hwp_python)


def verified_source(corpus: Path, record: dict) -> Path:
    """Resolve the raw source and confirm it still matches the manifest bytes."""
    try:
        path = corpus_tools.source_path(corpus, record.get("local_path"))
    except corpus_tools.CorpusError as exc:
        raise DocumentFailure("SOURCE_MISSING", str(exc)) from exc
    if not path.is_file():
        raise DocumentFailure("SOURCE_MISSING", f"missing raw source: {record['local_path']}")
    size, checksum = corpus_tools.digest(path)
    if (size, checksum) != (record["size_bytes"], record["sha256"]):
        raise DocumentFailure("SOURCE_INTEGRITY_MISMATCH",
                              f"{record['local_path']}: size={size} sha256={checksum}")
    return path


def blank_document(record: dict) -> dict:
    return dict(document_id=record["document_id"], source_type=record["source_type"],
                source=dict(local_path=record["local_path"], sha256=record["sha256"],
                            size_bytes=record["size_bytes"]),
                parse_status="FAILED", failure=None, text=None, repeat_identical=None,
                page_boundaries=None, page_count=None,
                section_boundaries=None, section_count=None)


def parse_document(record: dict, corpus: Path, *, pdftotext: str, hwp_python: str,
                   text_dir: Path, text_relative: str, repeat: int) -> dict:
    """Parse one manifest record. Failure is a recorded status, never an exception."""
    document = blank_document(record)
    try:
        if record["source_type"] not in SUPPORTED_TYPES:
            raise DocumentFailure("UNSUPPORTED_SOURCE_TYPE",
                                  f"P0 supports {'/'.join(sorted(SUPPORTED_TYPES))}, "
                                  f"not {record['source_type']}")
        path = verified_source(corpus, record)
        text, pages, sections = extract(record, path, pdftotext, hwp_python)
        payload = text.encode("utf-8")
        checksum = hashlib.sha256(payload).hexdigest()
        for _ in range(repeat - 1):
            again, again_pages, again_sections = extract(record, path, pdftotext, hwp_python)
            identical = (hashlib.sha256(again.encode("utf-8")).hexdigest() == checksum
                         and again_pages == pages and again_sections == sections)
            if not identical:
                raise DocumentFailure("NON_DETERMINISTIC_OUTPUT",
                                      "repeated extraction produced different output")
        if not text.strip():
            raise DocumentFailure("EMPTY_OUTPUT", "extraction produced no non-whitespace text")
        name = f"{record['document_id']}.txt"
        write_bytes(text_dir / name, payload)
        document.update(parse_status="SUCCESS", repeat_identical=True,
                        text=dict(path=f"{text_relative}/{name}", sha256=checksum,
                                  bytes=len(payload), characters=len(text)),
                        page_boundaries=pages,
                        page_count=len(pages) if pages else None,
                        section_boundaries=sections,
                        section_count=len(sections) if sections else None)
    except DocumentFailure as failure:
        document["failure"] = dict(code=failure.code, detail=failure.detail)
    return document


def corpus_version(corpus: Path) -> str:
    """Read the version from its sole owner, `corpus-scope.yaml` (§2.2, §3.1)."""
    scope = corpus / "corpus-scope.yaml"
    if not scope.is_file():
        raise ParserError(f"missing corpus scope: {scope}")
    matches = CORPUS_VERSION_PATTERN.findall(scope.read_text(encoding="utf-8"))
    if len(matches) != 1:
        raise ParserError(f"expected exactly one corpus_version in {scope}")
    return matches[0]


def relative(path: Path) -> str:
    """Repository-relative where possible, so a report travels with the repo."""
    resolved = path.resolve()
    if not resolved.is_relative_to(ROOT):
        return resolved.as_posix()
    return resolved.relative_to(ROOT).as_posix()


def write_bytes(path: Path, payload: bytes) -> None:
    """Publish complete bytes atomically so a partial file is never observed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".p0-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def validate(report: dict) -> dict:
    """Reject any report that misrepresents identity, boundaries or status."""
    canonical_bytes(report)
    errors = list(Draft202012Validator(SCHEMA).iter_errors(report))
    if errors:
        raise ParserError(f"report schema: {errors[0].message}")
    control = report["control"]
    expected_config = parser_config(PDFTOTEXT_VERSION, PYHWP_VERSION)
    if (control["implementation"] != IMPLEMENTATION
            or control["version"] != IMPLEMENTATION_VERSION
            or control["config"] != expected_config
            or control["config_sha256"] != hashlib.sha256(canonical_bytes(expected_config)).hexdigest()):
        raise ParserError("report does not match frozen P0 configuration identity")
    ids = [document["document_id"] for document in report["documents"]]
    if len(ids) != len(set(ids)):
        raise ParserError("duplicate document_id in report")
    for document in report["documents"]:
        where = document["document_id"]
        pages, sections = document["page_boundaries"], document["section_boundaries"]
        if document["parse_status"] == "FAILED":
            if document["failure"] is None:
                raise ParserError(f"{where}: FAILED requires a failure code")
            if any(value is not None for value in
                   (document["text"], document["repeat_identical"], pages, sections,
                    document["page_count"], document["section_count"])):
                raise ParserError(f"{where}: FAILED must not carry parse output")
            continue
        if document["failure"] is not None or document["text"] is None:
            raise ParserError(f"{where}: SUCCESS requires text and no failure")
        if document["repeat_identical"] is None:
            raise ParserError(f"{where}: SUCCESS requires a repeated-extraction observation")
        if document["source_type"] == "HWP":
            # HWP physical pages are not observable in the ParaText stream and
            # are never estimated; a page here would be invented.
            if pages is not None or document["page_count"] is not None:
                raise ParserError(f"{where}: HWP must not carry a physical page")
            if not sections or document["section_count"] != len(sections):
                raise ParserError(f"{where}: HWP requires its section identities")
            if [s["section"] for s in sections] != sorted(s["section"] for s in sections):
                raise ParserError(f"{where}: section identities must ascend")
        elif document["source_type"] == "PDF":
            if sections is not None or document["section_count"] is not None:
                raise ParserError(f"{where}: PDF must not carry a section identity")
            if not pages or document["page_count"] != len(pages):
                raise ParserError(f"{where}: PDF requires its page boundaries")
            if [p["page"] for p in pages] != list(range(1, len(pages) + 1)):
                raise ParserError(f"{where}: page identities must be 1-based and contiguous")
        else:
            raise ParserError(f"{where}: {document['source_type']} cannot succeed under P0")
        spans = pages or sections
        if any(span["char_start"] > span["char_end"] for span in spans):
            raise ParserError(f"{where}: boundary ends before it starts")
        if any(left["char_end"] > right["char_start"] for left, right in zip(spans, spans[1:])):
            raise ParserError(f"{where}: boundaries overlap or are unordered")
        if spans[-1]["char_end"] > document["text"]["characters"]:
            raise ParserError(f"{where}: boundary exceeds the extracted text")
    summary, documents = report["summary"], report["documents"]
    success = [d for d in documents if d["parse_status"] == "SUCCESS"]
    if (summary["document_count"], summary["success_count"], summary["failed_count"]) != (
            len(documents), len(success), len(documents) - len(success)):
        raise ParserError("summary disagrees with per-document status")
    if summary["deterministic"] != all(d["repeat_identical"] is True for d in success):
        raise ParserError("summary determinism disagrees with per-document observations")
    return report


def parse_corpus(corpus: Path, *, pdftotext: str, hwp_python: str, out_dir: Path,
                 repeat: int = 2) -> dict:
    """Parse every manifest record and return the validated P0 report."""
    if repeat < 2:
        raise ParserError("repeat must be at least 2 so determinism is observed")
    pdf_version, hwp_version = tool_versions(pdftotext, hwp_python)
    version = corpus_version(corpus)
    manifest = corpus / "manifest.jsonl"
    records = corpus_tools.load_manifest(corpus)
    for record in records:
        record.pop("_line", None)
        missing = {"document_id", "source_type", "local_path", "sha256", "size_bytes"} - record.keys()
        if missing:
            raise ParserError(f"manifest record misses {', '.join(sorted(missing))}")
    text_dir = out_dir / "text"
    text_relative = relative(text_dir)
    documents = [parse_document(record, corpus, pdftotext=pdftotext, hwp_python=hwp_python,
                                text_dir=text_dir, text_relative=text_relative, repeat=repeat)
                 for record in records]
    success = [d for d in documents if d["parse_status"] == "SUCCESS"]
    config = parser_config(pdf_version, hwp_version)
    report = dict(
        schema_version="1",
        control=dict(control_id=CONTROL_ID, implementation=IMPLEMENTATION,
                     version=IMPLEMENTATION_VERSION, config=config,
                     config_sha256=hashlib.sha256(canonical_bytes(config)).hexdigest()),
        source_corpus=dict(corpus_version=version, path=relative(manifest),
                           sha256=hashlib.sha256(manifest.read_bytes()).hexdigest()),
        text_output_dir=text_relative,
        documents=documents,
        summary=dict(document_count=len(documents), success_count=len(success),
                     failed_count=len(documents) - len(success),
                     deterministic=all(d["repeat_identical"] is True for d in success)),
    )
    return validate(report)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the frozen P0 baseline parser.")
    parser.add_argument("--corpus", required=True, type=Path)
    parser.add_argument("--out-dir", type=Path,
                        help="default: evaluation/parsed/<corpus_version>")
    parser.add_argument("--pdftotext", default="pdftotext")
    parser.add_argument("--hwp-python", default=sys.executable,
                        help="interpreter that owns the pinned pyhwp install")
    parser.add_argument("--repeat", type=int, default=2,
                        help="extractions per document; at least 2, so determinism is observed")
    parser.add_argument("--force", action="store_true",
                        help="replace an existing output directory")
    args = parser.parse_args()
    try:
        out_dir = args.out_dir or ROOT / "evaluation/parsed" / corpus_version(args.corpus)
        report_path = out_dir / "parse-report.json"
        if report_path.exists() and not args.force:
            raise ParserError(f"{report_path} exists; pass --force to replace it")
        report = parse_corpus(args.corpus, pdftotext=args.pdftotext,
                              hwp_python=args.hwp_python, out_dir=out_dir,
                              repeat=args.repeat)
        write_bytes(report_path, canonical_bytes(report))
    except (ParserError, corpus_tools.CorpusError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    for document in report["documents"]:
        text = document["text"]
        print(f"{document['parse_status']:8} {document['document_id']:30} "
              f"{document['source_type']:5} "
              f"{(text['bytes'] if text else 0):8} "
              f"{(text['sha256'] if text else '-')}")
    summary = report["summary"]
    print(f"{summary['success_count']}/{summary['document_count']} SUCCESS, "
          f"deterministic={summary['deterministic']}, report={relative(report_path)}")
    return 0 if summary["failed_count"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
