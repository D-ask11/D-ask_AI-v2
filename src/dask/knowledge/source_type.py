"""Source type detection from content — F-004, `api-specification.md` §4.4.

`source_type` of an uploaded document is a **server-verified** value. It is read
from the bytes, never from the filename extension or a client-declared
Content-Type, because both of those are whatever the caller chose to send.

Only the two types the Phase 1 upload contract accepts are recognised. HWPX,
HTML, DOCX, TXT and everything else come back as `None`, which the registration
service turns into `UnsupportedDocumentType`. Detecting a type is not the same as
supporting it: the service still checks the result against the parser's own
`supported_source_types` (corpus membership and parser support are distinct,
AGENTS.md §6).

HWPX is deliberately **not** detected here although the production parser reads it
(ADR-012 §3.7): the HWPX adapter serves the corpus bootstrap, whose `source_type`
comes from the manifest. TXT is the same: the production parser reads it, a
plain-text file has no signature to detect, and it enters only through the manifest
(ADR-013 §3.8). Accepting HWPX *uploads* is a change of the Document API
contract (`api-specification.md` §4.4) and is not made by that ADR.

    PDF   `%PDF-` within the first 1024 bytes — the tolerance PDF readers,
          including the P0 `pdftotext`, apply to leading garbage.
    HWP   an OLE2 Compound File (the HWP 5.0 container) whose `FileHeader`
          stream signature `HWP Document File` is present at a 64-byte-aligned
          offset, which is where a CFB (mini-)stream begins.

The HWP check is a **signature check, not a Compound File parse**. It separates
HWP 5.0 from the other OLE2 formats (DOC, XLS, PPT) and from HWPX, which is a ZIP
container and so never matches. Its possible miss is a non-HWP OLE2 file that
happens to carry the signature at an aligned offset: that file reaches the
parser, which refuses it as a PARSER System Failure. It is never indexed
silently, so the worst case is 500 in place of 415.

`source_type` stays a plain string for the reason `SourceDocument` gives: the corpus
`source_type` enum belongs to `corpus-manifest-spec.md`. The upload contract accepts
fewer types than that enum (`api-specification.md` §4.4): corpus membership is not
upload support.
"""

from __future__ import annotations

__all__ = ["detect_source_type"]

_PDF_MAGIC = b"%PDF-"
_PDF_HEADER_WINDOW = 1024

_CFB_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
# HWP 5.0 FileHeader: a 32-byte signature field, the text NUL-padded.
_HWP_SIGNATURE = b"HWP Document File".ljust(32, b"\x00")
_CFB_MINI_SECTOR = 64


def _is_hwp(content: bytes) -> bool:
    if not content.startswith(_CFB_MAGIC):
        return False
    start = content.find(_HWP_SIGNATURE)
    while start != -1:
        if start % _CFB_MINI_SECTOR == 0:
            return True
        start = content.find(_HWP_SIGNATURE, start + 1)
    return False


def detect_source_type(content: bytes) -> str | None:
    """`"PDF"`, `"HWP"`, or `None` when the bytes are neither."""
    if _PDF_MAGIC in content[:_PDF_HEADER_WINDOW]:
        return "PDF"
    if _is_hwp(content):
        return "HWP"
    return None
