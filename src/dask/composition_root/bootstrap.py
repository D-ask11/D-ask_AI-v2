"""Runtime index bootstrap — §4 `bootstrap / composition_root`, §35 UC-003.

The search index lives in process memory (service baseline §5), so every
process that answers questions starts with an index that is **not ready**
(§2.3.2) and has to load a corpus before retrieval means anything. This module
is that load, and nothing else:

    corpus package → M-series validation → retained raw bytes → SourceDocument
      → DocumentIndexingService.prepare_document × N   (parse → chunk → embed)
          into a staging buffer
      → one publication on the target                   (atomic)
            with a registry: DocumentPublicationPort.publish — the registry
                             entries and the chunks in one step
            without:         SearchIndexPort.index
      → mark_ready()

A hybrid load (M4-2) passes the BM25 index too. The same prepared chunks and
metadata go to it in the same publication. Both indexes then become ready in
one step, because readiness is their shared cell's single flag (M4-3).

It re-runs the production indexing path over the original sources. It never
reads a precomputed artifact — no parsed text, no C0 chunk payload, no
embedding, no benchmark result — because an index built from those would
describe the M1 pipeline, not the service (retrieval-benchmark-plan §5.1).

**Package validity.** A package the canonical validator refuses is refused
here too (`corpus_package.validate_corpus_package`). The manifest is read as an
input format, not adopted as the service model: only the fields F-004 / §24
already require of a registered document cross into `SourceDocument`.

**Active selection (ADR-009).** `load_corpus_package` returns every validated
document and is what the frozen evaluation runners call; it is unchanged. A
serving process that sets `DASK_CORPUS_ACTIVE_ONLY` goes through `load_corpus`
instead, which also applies `corpus_package.select_active` to the same read
records and hands `bootstrap_index` only the documents no other document
supersedes. `bootstrap_index` itself does not know about the policy: it indexes
and registers exactly what it is given, so the registry, the dense index and the
BM25 index still hold one document set and the publication is still atomic. The
superseded documents stay in the manifest and on disk; they are simply not
loaded into the serving index or the registry.

**Registry.** The start-up corpus is part of the Knowledge Base the Document API
serves, so each loaded document is also published to the document registry
under its manifest `document_id` and the SHA-256 of its bytes — in the same
publication step as its chunks (`InMemoryDocumentPublisher`), so the registry
and the index never disagree about the corpus. That is what makes
it visible to `GET /api/v1/documents/{id}` and makes an upload of the same bytes
a duplicate (NFR-D02). Two manifest records with identical bytes are accepted:
corpus membership is corpus-manifest-spec's to decide, and it does not forbid
them.

**All or nothing.** Every document is parsed, chunked and embedded into a
staging buffer before the target index is touched, and the buffer is committed
in one publication, which the in-memory stores apply atomically. A failure
anywhere — parser, embedding, or the publication itself — leaves the target
index (and registry) exactly as it was and not ready, so the same index can be
bootstrapped again once the cause is fixed. A partially loaded index marked
ready would report a missing document as an empty retrieval, which is the
System Failure → domain result conversion §31 forbids.
"""

from __future__ import annotations

import hashlib
import logging
import os
import stat
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from dask.ai.ports.embedding import EmbeddingPort
from dask.composition_root.corpus_package import (
    MANIFEST_NAME,
    ActiveSelection,
    read_manifest,
    select_active,
    source_path,
    validate_records,
)
from dask.infrastructure.persistence.in_memory_documents import (
    InMemoryDocumentPublisher,
    InMemoryDocumentRegistry,
)
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import DocumentIndexed, DocumentIndexingService
from dask.knowledge.parsing import DocumentParserPort
from dask.knowledge.registration import content_hash
from dask.knowledge.registry import RegisteredDocument

__all__ = ["LoadedCorpus", "bootstrap_index", "load_corpus", "load_corpus_package"]

_logger = logging.getLogger("dask.composition_root.bootstrap")


def _read_source_bytes(package: Path, local_path: str) -> bytes:
    """Open one package file without a check/open symlink race.

    `source_path` applies the canonical lexical/containment rules. The actual
    read then walks from an opened package-directory descriptor and refuses a
    symlink at every component with `O_NOFOLLOW`. Directory descriptors keep
    the traversal anchored even if a name is replaced while the walk is in
    progress; once the final regular-file descriptor is open, later renames or
    replacements cannot change the object being read.

    This is a runtime safety rule, not a new corpus-manifest semantic rule. The
    canonical validator still owns which `local_path` values are valid.
    """
    checked = source_path(package, local_path)
    if isinstance(checked, str):
        raise ValueError(f"{local_path}: {checked} (changed during loading)")

    # Normalize only after `source_path` has enforced the canonical rule. This
    # preserves valid nested paths while removing `.`/`..` before descriptor
    # traversal, so no component can ask openat(2) to leave the package fd.
    parts = Path(os.path.normpath(local_path)).parts
    if not parts or parts[0] == "..":
        raise ValueError(f"{local_path}: raw source changed during loading")

    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    file_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
    directory_fds: list[int] = []
    source_fd: int | None = None
    try:
        current_fd = os.open(package.resolve(), directory_flags)
        directory_fds.append(current_fd)
        for component in parts[:-1]:
            current_fd = os.open(component, directory_flags, dir_fd=current_fd)
            directory_fds.append(current_fd)
        source_fd = os.open(parts[-1], file_flags, dir_fd=current_fd)
        if not stat.S_ISREG(os.fstat(source_fd).st_mode):
            raise ValueError(f"{local_path}: raw source is not a regular file")

        chunks: list[bytes] = []
        while chunk := os.read(source_fd, 1024 * 1024):
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError as exc:
        # OS messages can contain host paths. Keep only the safe error type,
        # matching the service's other external failure boundaries.
        raise ValueError(
            f"{local_path}: raw source cannot be opened safely ({type(exc).__name__})"
        ) from None
    finally:
        if source_fd is not None:
            os.close(source_fd)
        for directory_fd in reversed(directory_fds):
            os.close(directory_fd)


@dataclass(frozen=True, slots=True)
class LoadedCorpus:
    """One validated package read once: every document, and which of them serve.

    `documents` is every manifest record's retained raw source, in manifest
    order. `selection` is `None` unless the active-only policy was applied, in
    which case `active` is the documents it keeps and `superseded_by` names, for
    each document it leaves out, the one that directly supersedes it. With no
    selection, `active` is every document and nothing is superseded.
    """

    documents: tuple[SourceDocument, ...]
    selection: ActiveSelection | None = None

    @property
    def active(self) -> tuple[SourceDocument, ...]:
        if self.selection is None:
            return self.documents
        keep = set(self.selection.active_ids)
        return tuple(document for document in self.documents if document.document_id in keep)

    @property
    def inactive(self) -> tuple[SourceDocument, ...]:
        if self.selection is None:
            return ()
        keep = set(self.selection.active_ids)
        return tuple(
            document for document in self.documents if document.document_id not in keep
        )

    @property
    def superseded_by(self) -> Mapping[str, str]:
        return MappingProxyType({}) if self.selection is None else self.selection.superseded_by


def load_corpus(manifest_path: str | Path, *, active_only: bool) -> LoadedCorpus:
    """Read one corpus package's retained raw sources, after M-series validation.

    `manifest_path` must name the package's `manifest.jsonl`, which is the file
    the canonical validator reads; the package root is its directory. Any
    violation is refused with every error listed — nothing is skipped, because
    a silently dropped document is indistinguishable at query time from one
    that has no answer.

    With `active_only`, `select_active` is applied to the records that were just
    validated and an ambiguous or contradictory relation raises
    `ActiveSelectionError` (a `ValueError`) instead of choosing a latest document.
    The order is: read manifest, M-series validation and raw SHA-256/size check
    (`validate_records`, which already reads every raw file), selection, then the
    sources are loaded as `SourceDocument`s. A refused selection therefore stops
    before the sources are loaded and before the caller builds an embedding model,
    not before the first raw byte is read. Without it no selection is made and no selection rule can
    refuse the package: the result is exactly what the package has always loaded.

    The manifest is read **once**: the records that were validated are the
    records that are loaded, so replacing the file after validation changes
    nothing. Each raw file is re-resolved (containment) and its bytes re-hashed
    at load, so a raw path or file swapped after validation is refused too.
    """
    manifest = Path(manifest_path)
    if manifest.name != MANIFEST_NAME:
        raise ValueError(f"the corpus manifest must be named {MANIFEST_NAME}: {manifest}")
    package = manifest.parent
    records, errors = read_manifest(package)
    errors = errors or validate_records(package, records)
    if errors:
        raise ValueError(
            f"corpus package is invalid ({len(errors)} error(s)): " + "; ".join(errors)
        )
    selection = select_active(records) if active_only else None

    documents: list[SourceDocument] = []
    for _, record in records:
        content = _read_source_bytes(package, record["local_path"])
        if (
            len(content) != record["size_bytes"]
            or hashlib.sha256(content).hexdigest() != record["sha256"]
        ):
            raise ValueError(f"{record['local_path']}: raw source changed during loading")
        documents.append(
            SourceDocument(
                document_id=record["document_id"],
                source_type=record["source_type"],
                title=record["title"],
                source_name=record["source_attachment_name"],
                source_uri=record["source_url"],
                content=content,
            )
        )
    return LoadedCorpus(documents=tuple(documents), selection=selection)


def load_corpus_package(manifest_path: str | Path) -> tuple[SourceDocument, ...]:
    """Every retained document of a validated package, in manifest order.

    The frozen evaluation runners call this; it applies no active selection and
    its behaviour and error messages are exactly what they were before
    `load_corpus` existed (ADR-009 keeps the evaluation path on the full corpus).
    """
    return load_corpus(manifest_path, active_only=False).documents


def bootstrap_index(
    *,
    parser: DocumentParserPort,
    embedding: EmbeddingPort,
    search_index: InMemoryExactSearchIndex,
    documents: Iterable[SourceDocument],
    registry: InMemoryDocumentRegistry | None = None,
    sparse_index: InMemoryBm25Index | None = None,
) -> tuple[DocumentIndexed, ...]:
    """Index every document through the production path, commit once, mark ready.

    `search_index` must be **empty and not ready**; anything else is refused
    before any work starts. `parser` and `embedding` must be the instances
    retrieval was built around —
    the caller passes `stack.parser` / `stack.embedding` from one `build_stack`,
    which keeps the load on the representation space retrieval reads (§17).

    Any failure propagates unchanged (`SystemFailure` from the parser, the
    embedding adapter or the store) with `search_index` untouched and not
    ready. An empty `documents` is a legitimate, ready, empty corpus (§2.3.2).

    With a `registry`, it must be empty too and built on `search_index`'s
    publication cell; every loaded document and its chunks are then published in
    one step before `mark_ready()`. A publication failure leaves both exactly
    as they were.

    Without one, `search_index` must be standalone. An index coupled to a
    registry is refused here, before any work — and would be refused by its
    cell at publication in any case, because a coupled cell accepts no
    search-only write.

    With a `sparse_index`, it must be empty, not ready, and in `search_index`'s
    cell (`InMemoryBm25Index.coupled_to`), and a `registry` is required. It is
    published in the same step, and the cell's one readiness flag makes it
    ready at the same instant as `search_index`.
    """
    if sparse_index is not None:
        if sparse_index.publication is not search_index.publication:
            raise ValueError("the sparse index must share the search index's publication cell")
        if registry is None:
            raise ValueError("a hybrid bootstrap publishes through the document registry")
        if sparse_index.is_ready or len(sparse_index):
            raise ValueError("the sparse index must be empty and not ready; bootstrap runs once")
    if search_index.is_ready:
        # A ready index has already declared its corpus complete; adding to it
        # would change membership underneath live queries.
        raise ValueError("the search index is already ready; bootstrap runs once")
    if len(search_index):
        # The loaded corpus must be exactly the validated package. Anything
        # already present came from somewhere else and would be declared ready
        # alongside it; refused before any document is parsed or embedded.
        raise ValueError(
            f"the search index is not empty ({len(search_index)} chunk(s) from "
            f"{len(search_index.document_ids)} document(s)); bootstrap needs an empty index"
        )
    if registry is None and search_index.publication.coupled:
        raise ValueError(
            "the search index is coupled to a document registry (and possibly a sparse "
            "index); bootstrap it with them so the corpus is published to all together"
        )
    if registry is not None and len(registry):
        raise ValueError(
            f"the document registry is not empty ({len(registry)} document(s)); "
            "bootstrap needs an empty registry"
        )
    publisher = (
        None
        if registry is None
        else InMemoryDocumentPublisher(
            registry=registry, search_index=search_index, sparse_index=sparse_index
        )
    )
    loaded = tuple(documents)
    staging = DocumentIndexingService(
        parser=parser, embedding=embedding, search_index=search_index
    )
    # Prepared only: nothing reaches the target until every document succeeded.
    prepared = tuple(staging.prepare_document(document) for document in loaded)
    chunks = [chunk for item in prepared for chunk in item.chunks]
    vectors = [vector for item in prepared for vector in item.vectors]
    metadata = [entry for item in prepared for entry in item.metadata]
    if publisher is None:
        search_index.index(chunks, vectors, metadata)
    else:
        publisher.publish(
            [
                RegisteredDocument(
                    document_id=document.document_id,
                    title=document.title,
                    source_name=document.source_name,
                    source_type=document.source_type,
                    content_hash=content_hash(document.content),
                )
                for document in loaded
            ],
            chunks,
            vectors,
            metadata,
        )
    indexed = tuple(item.indexed for item in prepared)
    # One transition for the whole cell: with a sparse index it is the same
    # flag, so the two legs become ready together (M4-3).
    search_index.mark_ready()
    # NFR-O02 / NFR-S05: identity and counts only, never document content.
    _logger.info(
        "search index bootstrapped",
        extra={
            "document_count": len(indexed),
            "chunk_count": sum(result.chunk_count for result in indexed),
        },
    )
    return indexed
