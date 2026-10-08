"""Indexing workflow — §13 Indexing Ownership, §35 UC-003, F-005.

    Document → Parse → Chunk → EmbeddingPort → SearchIndexPort

Knowledge owns *when* embedding and indexing happen; it owns neither
implementation (§13). Accordingly nothing in this module names a model, a
tokenizer, a vector store, a similarity metric or a dimension — it only holds
ports. §12 lists the same set as things Knowledge must not know.

The `Normalize` and `Metadata` stages of the §12 pipeline are present but
empty of policy on purpose: the P0-compatible parser applies no normalization
(`normalization: none`), and the metadata a chunk carries is exactly the
source traceability FR-C01 requires, built in `_evidence_metadata` below. No
corpus-level metadata (`topic_slug`, `published_at`, `supersedes`, …) is read
or invented here; that is corpus-manifest-spec's ownership.

Failure boundary (§31): parse, embedding and index failures are System
Failures and propagate. None of them is converted into a domain result, and in
particular none becomes `INSUFFICIENT_EVIDENCE` — that is an F-009 judgement
about *retrieved evidence*, not about a document that could not be indexed.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from dask.ai.ports.embedding import EmbeddingPort, Vector
from dask.ai.ports.search import SearchIndexPort
from dask.errors import FailedComponent, SystemFailure
from dask.ai.retrieval.evidence import SourceLocation, SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation, SectionLocation
from dask.knowledge.chunking import Chunk, chunk_document
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import DocumentParserPort, ParsedDocument

__all__ = [
    "DocumentIndexed",
    "DocumentIndexingService",
    "NoChunksError",
    "PreparedDocument",
    "parse_and_chunk",
]


class NoChunksError(ValueError):
    """Parsing succeeded but produced no chunk, so the document is not indexable."""


def parse_and_chunk(
    parser: DocumentParserPort, document: SourceDocument
) -> tuple[ParsedDocument, tuple[Chunk, ...]]:
    """Parse → chunk, the part of indexing that needs no embedding model.

    The single definition of "this document is indexable" up to the embedding
    step: `prepare_document` runs it for every indexed document, and the corpus
    pre-switch check (`dask.composition_root.corpus_check`) runs it to learn,
    before a corpus is switched, which documents the service would refuse.
    Parser failures propagate unchanged.
    """
    parsed = parser.parse(document)
    chunks = chunk_document(parsed)
    if not chunks:
        # Not a parse failure: the tool produced text but no boundary
        # carried any. F-005 requires a searchable chunk, so this document
        # is not indexable and must not be reported as indexed.
        raise NoChunksError(f"{document.document_id}: parsing produced no chunks")
    return parsed, chunks


@dataclass(frozen=True, slots=True)
class DocumentIndexed:
    """The F-005 success state, distinguishable from a failure.

    F-005 requires that a processed document yields at least one searchable
    chunk and that success is distinguishable from failure. Failure is an
    exception (§31), so reaching this value *is* the success signal;
    `chunk_count` makes the "one or more chunks" criterion observable.
    """

    document_id: str
    chunk_count: int
    boundary_count: int

    def __post_init__(self) -> None:
        if self.chunk_count < 1:
            raise ValueError("an indexed document has at least one chunk")


@dataclass(frozen=True, slots=True)
class PreparedDocument:
    """One document parsed, chunked and embedded, but not written anywhere.

    Exactly the three aligned sequences `SearchIndexPort.index` takes, plus the
    F-005 success record. A caller that has to make the index write visible
    together with another write (document registration) commits these itself.
    """

    indexed: DocumentIndexed
    chunks: tuple[Chunk, ...]
    vectors: tuple[Vector, ...]
    metadata: tuple[Mapping[str, object], ...]


def _source_ref(document: SourceDocument) -> SourceRef:
    return SourceRef(
        source_type=document.source_type,
        title=document.title,
        source_name=document.source_name,
        source_uri=document.source_uri,
    )


def _source_location(chunk: Chunk) -> SourceLocation:
    """The §24 location, built from the anchor the parser actually emitted."""
    span = CharSpan(start=chunk.char_start, end=chunk.char_end)
    if chunk.boundary_type == "page":
        return PageLocation(page=chunk.boundary_identity, span=span)
    if chunk.boundary_type == "section":
        # The chunker has already verified the stream identity.
        assert chunk.stream is not None
        return SectionLocation(section=chunk.boundary_identity, stream=chunk.stream, span=span)
    raise ValueError(f"no source location is defined for a {chunk.boundary_type} boundary")


class DocumentIndexingService:
    """UC-003 `index_document(document)` (§35)."""

    def __init__(
        self,
        parser: DocumentParserPort,
        embedding: EmbeddingPort,
        search_index: SearchIndexPort,
    ) -> None:
        self._parser = parser
        self._embedding = embedding
        self._search_index = search_index

    def index_document(self, document: SourceDocument) -> DocumentIndexed:
        prepared = self.prepare_document(document)
        self._search_index.index(prepared.chunks, prepared.vectors, prepared.metadata)
        return prepared.indexed

    def prepare_document(self, document: SourceDocument) -> PreparedDocument:
        """Parse → chunk → embed, stopping short of the index write.

        Every failure `index_document` can raise before the write is raised
        here, unchanged.
        """
        parsed, chunks = parse_and_chunk(self._parser, document)
        vectors = self._embedding.embed_documents([chunk.content for chunk in chunks])
        if len(vectors) != len(chunks):
            # The embedding adapter broke its port contract. That is an
            # infrastructure fault, not a caller error, so it is attributed
            # like any other provider failure (§31/§32) rather than raised as
            # a bare ValueError that no boundary knows how to classify.
            raise SystemFailure(
                FailedComponent.EXTERNAL_PROVIDER,
                f"the embedding port returned {len(vectors)} vectors "
                f"for {len(chunks)} chunks",
            )
        return PreparedDocument(
            indexed=DocumentIndexed(
                document_id=document.document_id,
                chunk_count=len(chunks),
                boundary_count=len(parsed.boundaries),
            ),
            chunks=tuple(chunks),
            vectors=tuple(vectors),
            metadata=tuple(self._evidence_metadata(document, chunk) for chunk in chunks),
        )

    @staticmethod
    def _evidence_metadata(document: SourceDocument, chunk: Chunk) -> Mapping[str, object]:
        """The FR-C01 traceability a retrieved chunk has to carry back.

        Passed through `SearchIndexPort` so that a search result can be turned
        into a `RetrievedEvidence` without the search adapter re-reading the
        document — the store never learns anything about parsing or chunking
        beyond what the chunk itself already says.

        The document title travels inside `SourceRef` rather than as a separate
        key. A second top-level entry would have to be read back and re-attached
        by every search adapter, and an adapter that forgot would produce
        searchable evidence with no title while still satisfying the port. The
        store copies `SourceRef` whole, so carrying the title there means it
        cannot be dropped on the way out.
        """
        return {
            "source": _source_ref(document),
            "source_location": _source_location(chunk),
        }
