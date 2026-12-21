"""TXT parser adapter — §19 Infrastructure, ADR-013.

A `TXT` source is the UTF-8 plain-text body of an official web post or static web page,
kept as a snapshot because the body is not a file that can be fetched (corpus-manifest-spec
§4.1). The post or page may have attachments or links to files; they are separate records and
never part of this text.
This adapter reads it with the Python standard library only.

It is a **new parser, not a P0 reproduction.** P0 never supported TXT, so there is
no frozen baseline to stay byte-compatible with; what it keeps from P0/C0 is the
*shape* of the output, so the existing chunker and citation path work unchanged
(the same choice ADR-012 made for HWPX):

    text            the non-blank lines of the file, each verbatim, joined by "\\n"
    boundaries      exactly one `section` boundary over the whole text, identity 0,
                    `stream` = `text`
    pages           none. A text file stores no page, and a citation page is never
                    invented (§24, ADR-013 §3.4)
    normalization   none beyond dropping lines that hold only whitespace
    tables          not reconstructed. A table copied out of a web page arrives as
                    one cell per line, and its rows, columns and merged cells are
                    **not** recovered here (ADR-013 §3.6)

Why one boundary. A boundary is what the *source tool* delimits, never what the
parser infers (`dask.knowledge.parsing`). A plain-text file delimits nothing:
treating a heading-looking line as a section start would be exactly the guess that
rule forbids, and which lines are headings is not something a text file says.

Why blank lines go. A web page copied as text carries a blank, or single-space,
line for most paragraph breaks. They hold no text, and keeping them would spend
the C0 chunk budget (800 characters, no overlap) on nothing. Every other line is
kept exactly as written, including its own leading and trailing spaces.

Untrusted input (ADR-013 §3.5). A file arrives from outside the process, so the
limits are checked before the cost is paid: size, valid UTF-8, no NUL. A UTF-8
byte-order mark is refused rather than silently stripped, because stripping would
make the parsed text differ from the registered bytes without a trace. Every
failure is a `PARSER_EXECUTION_FAILED` whose detail starts with `txt:` and names
the violated rule; nothing is repaired or skipped silently.
"""

from __future__ import annotations

from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import (
    DocumentParseError,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)

__all__ = ["MAX_TEXT_BYTES", "SUPPORTED_SOURCE_TYPES", "TEXT_STREAM", "TxtParser"]

SUPPORTED_SOURCE_TYPES = frozenset({"TXT"})

# The storage identity of the one section. `SectionLocation` requires a non-empty
# stream, and the chunker checks it against this exact value.
TEXT_STREAM = "text"

# A school notice is a few kilobytes. The bound exists so a hostile or mistaken file
# cannot make the process read an arbitrary amount, not to fit a real document.
MAX_TEXT_BYTES = 1024 * 1024

LINE_SEPARATOR = "\n"
_UTF8_BOM = b"\xef\xbb\xbf"


def _fail(detail: str) -> DocumentParseError:
    return DocumentParseError(ParseFailureCode.PARSER_EXECUTION_FAILED, f"txt: {detail}")


class TxtParser:
    """A `DocumentParserPort` for TXT, over the standard library."""

    @property
    def supported_source_types(self) -> frozenset[str]:
        return SUPPORTED_SOURCE_TYPES

    def parse(self, document: SourceDocument) -> ParsedDocument:
        if document.source_type not in SUPPORTED_SOURCE_TYPES:
            raise DocumentParseError(
                ParseFailureCode.UNSUPPORTED_SOURCE_TYPE,
                f"TXT parsing supports TXT, not {document.source_type}",
            )
        content = document.content
        if len(content) > MAX_TEXT_BYTES:
            raise _fail(f"file exceeds {MAX_TEXT_BYTES} bytes")
        if content.startswith(_UTF8_BOM):
            raise _fail("a UTF-8 byte-order mark is not accepted")
        if b"\x00" in content:
            raise _fail("file contains a NUL byte")
        try:
            decoded = content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _fail(f"file is not valid UTF-8 (byte {exc.start})") from None
        # `splitlines()` would also split on form feed, vertical tab and the Unicode
        # line separators, which are characters of the text and not line ends here.
        lines = [
            line
            for line in decoded.replace("\r\n", "\n").replace("\r", "\n").split("\n")
            if line.strip()
        ]
        if not lines:
            raise DocumentParseError(
                ParseFailureCode.EMPTY_OUTPUT, "extraction produced no non-whitespace text"
            )
        text = LINE_SEPARATOR.join(lines)
        return ParsedDocument(
            document_id=document.document_id,
            source_type=document.source_type,
            text=text,
            boundaries=(
                TextBoundary(
                    "section",
                    0,
                    char_start=0,
                    char_end=len(text),
                    stream=TEXT_STREAM,
                    paragraph_count=len(lines),
                ),
            ),
        )
