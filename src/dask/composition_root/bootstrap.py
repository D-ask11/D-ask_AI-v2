"""Runtime index bootstrap — §4 `bootstrap / composition_root`, §35 UC-003.

The search index lives in process memory (service baseline §5), so every
process that answers questions starts with an index that is **not ready**
(§2.3.2) and has to load a corpus before retrieval means anything. This module
is that load, and nothing else:

    corpus package → M-series validation → retained raw bytes → SourceDocument
      → DocumentIndexingService.index_document × N   (parse → chunk → embed)
          into a staging buffer
      → one SearchIndexPort.index(...) on the target  (atomic)
      → mark_ready()

It re-runs the production indexing path over the original sources. It never
reads a precomputed artifact — no parsed text, no C0 chunk payload, no
embedding, no benchmark result — because an index built from those would
describe the M1 pipeline, not the service (retrieval-benchmark-plan §5.1).

**Package validity.** A package the canonical validator refuses is refused
here too (`corpus_package.validate_corpus_package`). The manifest is read as an
input format, not adopted as the service model: only the fields F-004 / §24
already require of a registered document cross into `SourceDocument`.

**All or nothing.** Every document is parsed, chunked and embedded into a
staging buffer before the target index is touched, and the buffer is committed
with a single `index()` call, which `InMemoryExactSearchIndex` applies
atomically. A failure anywhere — parser, embedding, or the commit itself —
leaves the target exactly as it was and not ready, so the same index can be
bootstrapped again once the cause is fixed. A partially loaded index marked
ready would report a missing document as an empty retrieval, which is the
System Failure → domain result conversion §31 forbids.
"""

from __future__ import annotations

import hashlib
import logging
import os
import stat
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

from dask.ai.ports.embedding import EmbeddingPort, Vector
from dask.ai.ports.search import ChunkRef
from dask.composition_root.corpus_package import (
    MANIFEST_NAME,
    read_manifest,
    source_path,
    validate_records,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from dask.knowledge.document import SourceDocument
from dask.knowledge.indexing import DocumentIndexed, DocumentIndexingService
from dask.knowledge.parsing import DocumentParserPort

__all__ = ["bootstrap_index", "load_corpus_package"]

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


def load_corpus_package(manifest_path: str | Path) -> tuple[SourceDocument, ...]:
    """Read one corpus package's retained raw sources, after M-series validation.

    `manifest_path` must name the package's `manifest.jsonl`, which is the file
    the canonical validator reads; the package root is its directory. Any
    violation is refused with every error listed — nothing is skipped, because
    a silently dropped document is indistinguishable at query time from one
    that has no answer.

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
    return tuple(documents)


class _StagedWrites:
    """A `SearchIndexPort` that only collects: the staging side of the load."""

    def __init__(self) -> None:
        self.chunks: list[ChunkRef] = []
        self.vectors: list[Vector] = []
        self.metadata: list[Mapping[str, object]] = []

    def index(
        self,
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        if not (len(chunks) == len(vectors) == len(metadata)):
            raise SystemFailure(
                FailedComponent.SEARCH_STORE, "chunks, vectors and metadata must align"
            )
        self.chunks.extend(chunks)
        self.vectors.extend(vectors)
        self.metadata.extend(metadata)


def bootstrap_index(
    *,
    parser: DocumentParserPort,
    embedding: EmbeddingPort,
    search_index: InMemoryExactSearchIndex,
    documents: Iterable[SourceDocument],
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
    """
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
    staged = _StagedWrites()
    staging = DocumentIndexingService(parser=parser, embedding=embedding, search_index=staged)
    indexed = tuple(staging.index_document(document) for document in documents)
    search_index.index(staged.chunks, staged.vectors, staged.metadata)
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
