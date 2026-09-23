"""Document-level Request Errors — §31, `api-specification.md` §4.4 / §4.5.

All three are **Request Errors** in the §31 sense: the store and the pipeline
answered correctly, the request was simply not satisfiable. None of them is a
System Failure, and none is a new fourth failure kind.

They are distinct types rather than one `RequestError` with a string for the
same reason `dask.conversation.errors` is: the external contract gives each a
different code and HTTP status, and a transport must not have to parse a message
to tell them apart.

What they deliberately do **not** carry into `message`: the content hash, the
detected byte signature, or the id of the document an upload duplicates
(NFR-U03). Identifiers an operator needs are kept as attributes so the log can
name them (§32, NFR-O02) without the response body doing so.
"""

from __future__ import annotations

from dask.errors import RequestError

__all__ = ["DocumentAlreadyExists", "DocumentNotFound", "UnsupportedDocumentType"]


class DocumentNotFound(RequestError):
    """The requested `document_id` is not a registered document."""

    def __init__(self, document_id: str) -> None:
        super().__init__("문서를 찾을 수 없습니다.")
        self.document_id = document_id


class DocumentAlreadyExists(RequestError):
    """A document with byte-identical content is already registered.

    Identity is the SHA-256 of the file bytes — not the filename, the title or a
    path. `existing_document_id` is not kept: the hash is the only thing the
    check compares, and naming the other document in a log line would tie two
    uploads together for no operational gain.
    """

    def __init__(self) -> None:
        super().__init__("동일한 내용의 문서가 이미 등록되어 있습니다.")


class UnsupportedDocumentType(RequestError):
    """The uploaded bytes are not a format this deployment can index.

    Decided from the content, never from the filename or a client-declared type:
    `source_type` is a server-verified value.
    """

    def __init__(self) -> None:
        super().__init__("지원하지 않는 문서 형식입니다. PDF 또는 HWP 파일만 등록할 수 있습니다.")
