"""Knowledge module — §12 / §13.

Owns document, parsing, normalization, metadata, chunking, document
registration and the indexing workflow. It knows *when* embedding and indexing
must happen but owns neither implementation (§13); it is injected with the
embedding capability owned by AI Retrieval (§15).

Must not know (§12): a concrete embedding model, vector DB SDK, embedding
provider, search engine SDK or product name.

Phase 1 fixes `visibility = public`; ACL filtering is a later phase (§12,
NFR-S03).

The M2-3 slice implements the indexing pipeline. The parser/chunking decision
(ADR-002) is still unwritten, so the parser and chunker reproduce the M1
`P0`/`C0` baselines as *provisional service baselines* — benchmark controls
carried into the service to make the path runnable, not adopted technology
(retrieval-benchmark-plan §5.1).
"""

from dask.knowledge.chunking import Chunk, chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import DocumentIndexed, DocumentIndexingService
from dask.knowledge.parsing import (
    DocumentParseError,
    DocumentParserPort,
    ParsedDocument,
    ParseFailureCode,
    TextBoundary,
)

__all__ = [
    "Chunk",
    "DocumentIndexed",
    "DocumentIndexingService",
    "DocumentParseError",
    "DocumentParserPort",
    "ParseFailureCode",
    "ParsedDocument",
    "SourceDocument",
    "TextBoundary",
    "chunk_document",
]
