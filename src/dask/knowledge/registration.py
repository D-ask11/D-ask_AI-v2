"""Document registration — F-004 → F-005, §35 UC-003, `api-specification.md` §4.4.

    detect source_type → SHA-256 → reserve → prepare_document → publish

This is the only place an uploaded document's `document_id` is minted, its
`source_type` decided and its duplicate status checked. Parsing, chunking and
embedding are **not** re-implemented here: they are the existing
`DocumentIndexingService`, whose `prepare_document` is `index_document` minus
the index write.

All or nothing (§31, api-specification §4.4):

    reserve      the hash is claimed; nothing is visible
    prepare      parse → chunk → embed; nothing is written
    publish      `DocumentPublicationPort.publish` makes the registry entry and
                 the chunks visible in one step — the only write this path makes

The index write is deliberately not made on its own. Committing it first and
registering second would expose a window in which retrieval returns a document
the registry does not know, and a registry failure after that commit would leave
it there. Here there is nothing to undo: a failure at any stage, publication
included, means nothing was published. The claim is released and the failure
propagates unchanged, so the same bytes can be uploaded again once the cause is
fixed.
"""

from __future__ import annotations

import hashlib
import logging
import uuid
from collections.abc import Callable

from dask.knowledge.document import SourceDocument
from dask.knowledge.errors import DocumentAlreadyExists, UnsupportedDocumentType
from dask.knowledge.indexing import DocumentIndexingService
from dask.knowledge.registry import (
    DocumentPublicationPort,
    DocumentRegistryPort,
    RegisteredDocument,
)
from dask.knowledge.source_type import detect_source_type

__all__ = ["DOCUMENT_ID_PREFIX", "DocumentRegistrationService", "content_hash"]

_logger = logging.getLogger("dask.knowledge.registration")

# Prefixed like `conv_` / `msg_` so an id in a log line says what it names. The
# prefix is part of the value, not a parsed field. Start-up corpus documents keep
# their manifest `document_id`; the two forms share one registry and one index,
# both of which refuse a repeated id.
DOCUMENT_ID_PREFIX = "doc_"


def _new_id(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex}"


def content_hash(content: bytes) -> str:
    """NFR-D02 duplicate identity: the SHA-256 of the original bytes."""
    return hashlib.sha256(content).hexdigest()


class DocumentRegistrationService:
    """Register one uploaded document into the Knowledge Base (UC-003)."""

    def __init__(
        self,
        registry: DocumentRegistryPort,
        indexing: DocumentIndexingService,
        publication: DocumentPublicationPort,
        *,
        supported_source_types: frozenset[str],
        id_factory: Callable[[str], str] = _new_id,
    ) -> None:
        # `supported_source_types` is the parser adapter's own statement of what
        # it can extract, passed in by the Composition Root, so the 415 decision
        # follows the parser rather than a second list kept here.
        self._registry = registry
        self._indexing = indexing
        self._publication = publication
        self._supported = supported_source_types
        self._id_factory = id_factory

    def register(self, *, title: str, source_name: str, content: bytes) -> RegisteredDocument:
        """Index the document and make it visible, or raise with nothing left behind.

        Raises `UnsupportedDocumentType` or `DocumentAlreadyExists` before any
        pipeline work. A pipeline failure (`SystemFailure` or otherwise)
        propagates after the hash claim is released.
        """
        source_type = detect_source_type(content)
        if source_type is None or source_type not in self._supported:
            raise UnsupportedDocumentType()

        digest = content_hash(content)
        if not self._registry.reserve(digest):
            raise DocumentAlreadyExists()

        try:
            document = SourceDocument(
                document_id=self._id_factory(DOCUMENT_ID_PREFIX),
                source_type=source_type,
                title=title,
                source_name=source_name,
                content=content,
            )
            prepared = self._indexing.prepare_document(document)
            registered = RegisteredDocument(
                document_id=document.document_id,
                title=document.title,
                source_name=document.source_name,
                source_type=document.source_type,
                content_hash=digest,
            )
            self._publication.publish(
                [registered], prepared.chunks, prepared.vectors, prepared.metadata
            )
        except BaseException:
            self._registry.release(digest)
            raise

        # NFR-O02 / NFR-S05: identity and counts only — no title, no content.
        _logger.info(
            "document registered",
            extra={
                "document_id": registered.document_id,
                "source_type": registered.source_type,
                "chunk_count": prepared.indexed.chunk_count,
            },
        )
        return registered
