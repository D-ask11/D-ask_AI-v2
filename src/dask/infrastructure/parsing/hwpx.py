"""HWPX parser adapter — §19 Infrastructure, ADR-012.

HWPX is a ZIP package (OWPML) whose body text lives in `Contents/section{n}.xml`.
This adapter extracts it with the Python standard library only (`zipfile`,
`xml.etree.ElementTree`): ADR-012 §3.2 records why no new dependency, no format
conversion and no change to `P0CompatibleParser` was chosen.

It is a **new parser, not a P0 reproduction.** P0 never supported HWPX
(retrieval-benchmark-plan §5.1, ADR-006 §3.3), so there is no frozen baseline to
stay byte-compatible with; what it does keep from P0/C0 is the *shape* of the
output, so the existing chunker and citation path work unchanged:

    text            paragraphs joined by "\\n", sections joined by "\\n"
    boundaries      one `section` boundary per `Contents/section{n}.xml`, 0-based,
                    `stream` = the entry name that was actually read
    pages           none. The package stores no physical page, and a citation
                    page is never invented (§24, ADR-012 §3.4)
    normalization   none
    tables          not reconstructed; cell paragraphs are emitted in reading
                    order, merged cells included once (ADR-012 §3.8)

Reading order. Text is emitted in document order, one line per non-empty
paragraph (`hp:p`). A paragraph nested inside another — a table cell, a text
box, a footnote — ends the enclosing paragraph's line *before* it, so a table is
read row by row, cell by cell, exactly where it sits between the text around it.
Gathering every `hp:t` into one list would still be document order, but would
glue a cell's paragraphs onto the paragraph that holds the table.

Inline text. `hp:t` is mixed content: `hp:titleMark` and similar children carry
text in their `tail`, which `Element.text` alone drops (observed in the first real
document, where it lost "가정통신문"). Tabs, line breaks and the two non-breaking
spaces are kept as whitespace so adjacent words are not glued together.

Untrusted input (ADR-012 §3.6). A package arrives from outside the process, so
every limit below is checked before the cost is paid: entry count, declared and
actual decompressed size, compression ratio, encryption, duplicate entry names,
XML element count and nesting depth, and a wall-clock deadline. DTDs and entity
declarations are refused outright — OWPML has neither, so refusing them removes
the entity-expansion class of attack instead of relying on the XML library's
mitigation. Every failure is a `PARSER_EXECUTION_FAILED` whose detail starts with
`hwpx:` and names the violated rule; nothing is skipped silently.

The parse runs in-process, unlike the P0 tools that run as child processes. The
size, element and depth limits bound the work and the deadline bounds the wait,
but a single C-level call (zlib, expat) cannot be interrupted, which is why the
limits are checked before the data is handed to it.
"""

from __future__ import annotations

import io
import math
import re
import time
import xml.etree.ElementTree as ET
import zipfile
import zlib
from collections import Counter

from dask.infrastructure.parsing.p0_compatible import DEFAULT_PARSE_TIMEOUT_SECONDS
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)

__all__ = [
    "HWPX_MIMETYPE",
    "HwpxParser",
    "MAX_COMPRESSION_RATIO",
    "MAX_ENTRIES",
    "MAX_PACKAGE_BYTES",
    "MAX_SECTION_BYTES",
    "MAX_TOTAL_SECTION_BYTES",
    "MAX_TOTAL_UNCOMPRESSED_BYTES",
    "MAX_XML_DEPTH",
    "MAX_XML_ELEMENTS",
    "SECTION_STREAM",
    "SUPPORTED_SOURCE_TYPES",
]

SUPPORTED_SOURCE_TYPES = frozenset({"HWPX"})

HWPX_MIMETYPE = b"application/hwp+zip"
_MIMETYPE_ENTRY = "mimetype"
SECTION_STREAM = "Contents/section{index}.xml"
_SECTION_ENTRY = re.compile(r"^Contents/section([0-9]+)\.xml\Z")

# The limits are ceilings far above any school document, not tuned budgets: the
# first real document is 143 KB packed, one 83 KB section, 12 entries, ratio 9.
MAX_PACKAGE_BYTES = 100 * 1024 * 1024  # same ceiling corpus_tools applies to a fetch
MAX_ENTRIES = 1024
MAX_TOTAL_UNCOMPRESSED_BYTES = 512 * 1024 * 1024  # declared, over every entry
MAX_SECTION_BYTES = 32 * 1024 * 1024  # one section XML, actually read
MAX_TOTAL_SECTION_BYTES = 64 * 1024 * 1024  # all section XML, actually read
MAX_COMPRESSION_RATIO = 100
_RATIO_FLOOR_BYTES = 1024 * 1024  # a tiny entry cannot be a meaningful bomb
MAX_XML_ELEMENTS = 2_000_000
MAX_XML_DEPTH = 128
_DEADLINE_STRIDE = 4096

_ALLOWED_COMPRESSION = frozenset({zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED})

_NS_PARAGRAPH = "http://www.hancom.co.kr/hwpml/2011/paragraph"
_NS_SECTION = "http://www.hancom.co.kr/hwpml/2011/section"
_SECTION_ROOT = f"{{{_NS_SECTION}}}sec"
_PARAGRAPH = f"{{{_NS_PARAGRAPH}}}p"
_TEXT = f"{{{_NS_PARAGRAPH}}}t"

# Inline children of `hp:t` that stand for a character. Everything else
# (`titleMark`, `markpenBegin`, ...) contributes only its tail text.
_INLINE_CHARACTER = {
    f"{{{_NS_PARAGRAPH}}}tab": "\t",
    f"{{{_NS_PARAGRAPH}}}lineBreak": "\n",
    f"{{{_NS_PARAGRAPH}}}nbSpace": " ",
    f"{{{_NS_PARAGRAPH}}}fwSpace": " ",
    f"{{{_NS_PARAGRAPH}}}hyphen": "-",
}

_XML_DECLARED_ENCODING = re.compile(
    rb"""^\s*<\?xml[^>]*?\bencoding\s*=\s*["']([^"']+)["']""", re.IGNORECASE
)
_FORBIDDEN_XML_DECLARATIONS = (b"<!DOCTYPE", b"<!ENTITY")
_UTF16_BOMS = (b"\xff\xfe", b"\xfe\xff")

PARAGRAPH_SEPARATOR = "\n"


def _fail(detail: str) -> DocumentParseError:
    return DocumentParseError(ParseFailureCode.PARSER_EXECUTION_FAILED, f"hwpx: {detail}")


def _timeout(timeout_seconds: float) -> DocumentParseError:
    return DocumentParseError(
        ParseFailureCode.PARSER_TIMEOUT, f"hwpx: exceeded {timeout_seconds}s"
    )


def _inline_text(element: ET.Element) -> str:
    """The text of one `hp:t`, including what follows its inline children."""
    parts = [element.text or ""]
    for child in element:
        parts.append(_INLINE_CHARACTER.get(child.tag, ""))
        parts.append(child.tail or "")
    return "".join(parts)


class HwpxParser:
    """A `DocumentParserPort` for HWPX, over the standard library.

    `timeout_seconds` is required to be finite and positive, as for the P0 adapter
    (NFR-R02): there is no way to ask for an unbounded wait.
    """

    def __init__(self, *, timeout_seconds: float = DEFAULT_PARSE_TIMEOUT_SECONDS) -> None:
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool):
            raise ValueError("timeout_seconds must be a finite positive number")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a finite positive number")
        self._timeout_seconds = timeout_seconds

    @property
    def supported_source_types(self) -> frozenset[str]:
        return SUPPORTED_SOURCE_TYPES

    # --------------------------------------------------------------- package

    @staticmethod
    def _open(content: bytes) -> zipfile.ZipFile:
        if len(content) > MAX_PACKAGE_BYTES:
            raise _fail(f"package exceeds {MAX_PACKAGE_BYTES} bytes")
        try:
            return zipfile.ZipFile(io.BytesIO(content))
        except (zipfile.BadZipFile, ValueError, OSError, EOFError, OverflowError) as exc:
            raise _fail(f"not a readable ZIP package: {exc}") from exc

    @staticmethod
    def _check_entries(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
        """Refuse a package whose *declared* shape is already unacceptable."""
        entries = archive.infolist()
        if len(entries) > MAX_ENTRIES:
            raise _fail(f"{len(entries)} entries exceed the limit of {MAX_ENTRIES}")
        names = Counter(entry.filename for entry in entries)
        duplicated = sorted(name for name, count in names.items() if count > 1)
        if duplicated:
            raise _fail(f"duplicate entry name: {duplicated[0]!r}")
        declared = 0
        for entry in entries:
            if entry.flag_bits & 0x1:
                raise _fail(f"encrypted entry: {entry.filename!r}")
            declared += entry.file_size
            if (
                entry.file_size > _RATIO_FLOOR_BYTES
                and entry.file_size > MAX_COMPRESSION_RATIO * max(entry.compress_size, 1)
            ):
                raise _fail(
                    f"compression ratio of {entry.filename!r} exceeds {MAX_COMPRESSION_RATIO}:1"
                )
        if declared > MAX_TOTAL_UNCOMPRESSED_BYTES:
            raise _fail(f"declared uncompressed size exceeds {MAX_TOTAL_UNCOMPRESSED_BYTES} bytes")
        return entries

    @staticmethod
    def _read(archive: zipfile.ZipFile, entry: zipfile.ZipInfo, limit: int) -> bytes:
        if entry.compress_type not in _ALLOWED_COMPRESSION:
            raise _fail(f"unsupported compression method in {entry.filename!r}")
        if entry.file_size > limit:
            raise _fail(f"{entry.filename!r} declares {entry.file_size} bytes, over {limit}")
        try:
            with archive.open(entry) as stream:
                # One byte past the limit: a header that understates the size
                # cannot make the read unbounded, and an overflow is visible.
                data = stream.read(limit + 1)
        except (zipfile.BadZipFile, ValueError, OSError, EOFError, zlib.error) as exc:
            raise _fail(f"corrupt entry {entry.filename!r}: {exc}") from exc
        if len(data) > limit:
            raise _fail(f"{entry.filename!r} exceeds {limit} bytes when decompressed")
        return data

    def _check_mimetype(self, archive: zipfile.ZipFile, entries: list[zipfile.ZipInfo]) -> None:
        entry = next((e for e in entries if e.filename == _MIMETYPE_ENTRY), None)
        if entry is None:
            raise _fail("missing 'mimetype' entry: not an HWPX package")
        wrong = _fail(f"mimetype is not {HWPX_MIMETYPE.decode()!r}")
        limit = len(HWPX_MIMETYPE) + 16  # room for a trailing newline, nothing more
        if entry.file_size > limit:
            raise wrong
        if self._read(archive, entry, limit).strip() != HWPX_MIMETYPE:
            raise wrong

    @staticmethod
    def _section_entries(entries: list[zipfile.ZipInfo]) -> list[tuple[int, zipfile.ZipInfo]]:
        """`Contents/section{n}.xml` in numeric order, which must be gap-free from 0.

        A missing middle section would silently drop its text, so it is refused.
        The order is numeric, not lexical (`section10` follows `section9`), and
        is the order HWP's `BodyText/Section{n}` already uses.
        """
        found: list[tuple[int, zipfile.ZipInfo]] = []
        for entry in entries:
            match = _SECTION_ENTRY.match(entry.filename)
            if match is None:
                continue
            index = int(match.group(1))
            if match.group(1) != str(index):
                raise _fail(f"non-canonical section name: {entry.filename!r}")
            found.append((index, entry))
        if not found:
            raise _fail("no Contents/section{n}.xml entry")
        found.sort(key=lambda item: item[0])
        if [index for index, _ in found] != list(range(len(found))):
            raise _fail("section entries are not contiguous from section0")
        return found

    # ------------------------------------------------------------------- xml

    @staticmethod
    def _check_xml_prologue(data: bytes, entry_name: str) -> None:
        if data.startswith(_UTF16_BOMS) or b"\x00" in data[:4]:
            raise _fail(f"{entry_name!r} is not UTF-8")
        declared = _XML_DECLARED_ENCODING.match(data)
        if declared is not None and declared.group(1).lower() != b"utf-8":
            encoding = declared.group(1).decode("ascii", "replace")
            raise _fail(f"{entry_name!r} declares encoding {encoding!r}, not UTF-8")
        for marker in _FORBIDDEN_XML_DECLARATIONS:
            if marker in data:
                raise _fail(f"{entry_name!r} contains a {marker.decode()} declaration")
        try:
            data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _fail(f"{entry_name!r} is not valid UTF-8: {exc}") from exc

    def _paragraphs(self, data: bytes, entry_name: str, deadline: float) -> list[str]:
        """Non-empty paragraph texts of one section, in reading order."""
        self._check_xml_prologue(data, entry_name)
        paragraphs: list[str] = []
        open_paragraphs: list[list[str]] = []

        def flush(parts: list[str]) -> None:
            text = "".join(parts)
            parts.clear()
            if text:
                paragraphs.append(text)

        depth = 0
        elements = 0
        events = 0
        seen_root = False
        try:
            for event, element in ET.iterparse(io.BytesIO(data), events=("start", "end")):
                events += 1
                if events % _DEADLINE_STRIDE == 0 and time.monotonic() > deadline:
                    raise _timeout(self._timeout_seconds)
                if event == "start":
                    depth += 1
                    elements += 1
                    if depth > MAX_XML_DEPTH:
                        raise _fail(f"{entry_name!r} nests deeper than {MAX_XML_DEPTH}")
                    if elements > MAX_XML_ELEMENTS:
                        raise _fail(f"{entry_name!r} has more than {MAX_XML_ELEMENTS} elements")
                    if not seen_root:
                        seen_root = True
                        if element.tag != _SECTION_ROOT:
                            raise _fail(f"{entry_name!r} root is {element.tag!r}, not hs:sec")
                    if element.tag == _PARAGRAPH:
                        # A nested paragraph ends the enclosing one's line so far.
                        if open_paragraphs:
                            flush(open_paragraphs[-1])
                        open_paragraphs.append([])
                    continue
                depth -= 1
                if element.tag == _TEXT:
                    if open_paragraphs:
                        open_paragraphs[-1].append(_inline_text(element))
                    element.clear()
                elif element.tag == _PARAGRAPH:
                    flush(open_paragraphs.pop())
        except ET.ParseError as exc:
            raise _fail(f"{entry_name!r} is not well-formed XML: {exc}") from exc
        if not seen_root:
            raise _fail(f"{entry_name!r} is empty")
        return paragraphs

    # ----------------------------------------------------------------- parse

    def parse(self, document: SourceDocument) -> ParsedDocument:
        if document.source_type not in SUPPORTED_SOURCE_TYPES:
            raise DocumentParseError(
                ParseFailureCode.UNSUPPORTED_SOURCE_TYPE,
                f"HWPX parsing supports HWPX, not {document.source_type}",
            )
        deadline = time.monotonic() + self._timeout_seconds
        archive = self._open(document.content)
        try:
            entries = self._check_entries(archive)
            self._check_mimetype(archive, entries)
            sections = self._section_entries(entries)
            parts: list[str] = []
            boundaries: list[TextBoundary] = []
            start = 0
            total_read = 0
            for index, entry in sections:
                if time.monotonic() > deadline:
                    raise _timeout(self._timeout_seconds)
                data = self._read(archive, entry, MAX_SECTION_BYTES)
                total_read += len(data)
                if total_read > MAX_TOTAL_SECTION_BYTES:
                    raise _fail(f"section XML exceeds {MAX_TOTAL_SECTION_BYTES} bytes in total")
                paragraphs = self._paragraphs(data, entry.filename, deadline)
                body = PARAGRAPH_SEPARATOR.join(paragraphs)
                parts.append(body)
                boundaries.append(
                    TextBoundary(
                        "section",
                        index,
                        char_start=start,
                        char_end=start + len(body),
                        stream=SECTION_STREAM.format(index=index),
                        paragraph_count=len(paragraphs),
                    )
                )
                start += len(body) + len(PARAGRAPH_SEPARATOR)
        finally:
            archive.close()
        text = PARAGRAPH_SEPARATOR.join(parts)
        if not text.strip():
            raise DocumentParseError(
                ParseFailureCode.EMPTY_OUTPUT, "extraction produced no non-whitespace text"
            )
        return ParsedDocument(
            document_id=document.document_id,
            source_type=document.source_type,
            text=text,
            boundaries=tuple(boundaries),
        )
