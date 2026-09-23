"""Document registry and publication — F-004, NFR-D02, `api-specification.md` §4.4 / §4.5.

The index holds chunks; nothing held *documents*. The Document API needs a
place where a registered document's identity and metadata live, and where the
content hash that decides duplication (NFR-D02) is kept — the search index is
the wrong owner for either, because it is a read model keyed by chunk and
ADR-003 may replace it with a product that has no notion of a document at all.

`RegisteredDocument` is what F-004 requires of a registered document plus the
content hash. It is not the corpus manifest record: corpus-level metadata
(`topic_slug`, `published_at`, `supersedes`, …) stays owned by
corpus-manifest-spec and does not cross into the service model.

Two ports, because two different things have to be guaranteed:

    DocumentRegistryPort       reads, and the duplicate claim
        reserve(content_hash)  claim the hash; invisible to `get`
        release(content_hash)  give the claim back after a failed pipeline
        get / len              published documents only

    DocumentPublicationPort    the single visibility step
        publish(documents, chunks, vectors, metadata)
                               the documents become visible to `get` and their
                               chunks to search **at the same instant**, or
                               neither does

Publication is not a registry method on purpose. A registry write that could
happen on its own would reopen the split this design closes: a document in the
index but not the registry (a 500 that is nevertheless retrievable) or in the
registry but not the index (a 201 that is not retrievable).

A reserved hash already makes a concurrent upload of the same bytes a duplicate,
so two simultaneous identical uploads cannot both be indexed (NFR-P03).

Failure attribution (§31 / §32): a store fault is
`SystemFailure(FailedComponent.DATABASE, ...)`, a search-store refusal is
`SEARCH_STORE`. "Not found" and "hash already taken" are normal answers
(`None` / `False`), not faults; what they mean to a caller is decided by the
code that asked.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from dask.ai.ports.embedding import Vector
from dask.ai.ports.search import ChunkRef

__all__ = ["DocumentPublicationPort", "DocumentRegistryPort", "RegisteredDocument"]


@dataclass(frozen=True, slots=True)
class RegisteredDocument:
    """One Knowledge Base document, as the registry knows it.

    `content_hash` is the lowercase hex SHA-256 of the original bytes. It is an
    internal duplicate key and is never part of an external view.
    """

    document_id: str
    title: str
    source_name: str
    source_type: str
    content_hash: str

    def __post_init__(self) -> None:
        for name in ("document_id", "title", "source_name", "source_type", "content_hash"):
            if not getattr(self, name).strip():
                raise ValueError(f"{name} must be non-empty")


@runtime_checkable
class DocumentRegistryPort(Protocol):
    def __len__(self) -> int:
        """The number of published documents. Reservations are not counted."""
        ...

    def reserve(self, content_hash: str) -> bool:
        """Claim `content_hash` for a registration in progress.

        Returns `False` when a published document already has this hash or
        another registration holds the claim. Atomic with respect to other
        `reserve` calls and to publication.
        """
        ...

    def release(self, content_hash: str) -> None:
        """Give back a claim whose registration failed. Idempotent."""
        ...

    def get(self, document_id: str) -> RegisteredDocument | None:
        """The published document, or `None`. Reservations are invisible."""
        ...


@runtime_checkable
class DocumentPublicationPort(Protocol):
    def publish(
        self,
        documents: Sequence[RegisteredDocument],
        chunks: Sequence[ChunkRef],
        vectors: Sequence[Vector],
        metadata: Sequence[Mapping[str, object]],
    ) -> None:
        """Make `documents` and their indexed chunks visible together, or neither.

        On return, every document is returned by the registry's `get` and every
        chunk is searchable. On a raise, no reader has observed — and none will
        observe — any part of the call. Claims held for the documents' hashes
        are consumed on success and left to the caller on failure.

        Byte-identical documents that arrive together are accepted: the start-up
        corpus is validated by the corpus-manifest-spec M-series, which owns
        corpus membership and does not forbid two records with the same bytes.
        """
        ...
