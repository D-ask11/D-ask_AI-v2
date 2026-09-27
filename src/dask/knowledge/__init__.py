"""Knowledge module — §12 / §13.

Owns document, parsing, normalization, metadata, chunking, document
registration and the indexing workflow. It knows *when* embedding and indexing
must happen but owns neither implementation (§13); it is injected with the
embedding capability owned by AI Retrieval (§15).

Must not know (§12): a concrete embedding model, vector DB SDK, embedding
provider, search engine SDK or product name.

Phase 1 fixes `visibility = public`; ACL filtering is a later phase (§12,
NFR-S03).

The M2-3 slice implements the indexing pipeline. The Document API slice adds
registration on top of it (`registration`, `registry`): source-type detection,
content-hash duplicate refusal and one publication step that makes a document
visible to the registry and to search together. Parsing, chunking and embedding
are still `DocumentIndexingService` (`prepare_document`). The parser and chunker
reproduce the M1 `P0`/`C0` baselines. ADR-002 accepted C0 as the Phase 1
chunking; the parser remains `Proposed`, so P0 is a *provisional service
baseline* — a benchmark control carried into the service to make the path
runnable, not adopted technology (retrieval-benchmark-plan §5.1).
"""

from dask.knowledge.chunking import Chunk, chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.errors import (
    DocumentAlreadyExists,
    DocumentNotFound,
    UnsupportedDocumentType,
)
from dask.knowledge.indexing import (
    DocumentIndexed,
    DocumentIndexingService,
    PreparedDocument,
)
from dask.knowledge.parsing import (
    DocumentParseError,
    DocumentParserPort,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)
from dask.knowledge.registration import DocumentRegistrationService
from dask.knowledge.registry import (
    DocumentPublicationPort,
    DocumentRegistryPort,
    RegisteredDocument,
)
from dask.knowledge.source_type import detect_source_type

__all__ = [
    "Chunk",
    "DocumentAlreadyExists",
    "DocumentIndexed",
    "DocumentIndexingService",
    "DocumentNotFound",
    "DocumentParseError",
    "DocumentParserPort",
    "DocumentPublicationPort",
    "DocumentRegistrationService",
    "DocumentRegistryPort",
    "ParseFailureCode",
    "ParsedDocument",
    "PreparedDocument",
    "RegisteredDocument",
    "SourceDocument",
    "TextBoundary",
    "UnsupportedDocumentType",
    "chunk_document",
    "detect_source_type",
]
