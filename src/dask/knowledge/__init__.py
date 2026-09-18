"""Knowledge module — §12 / §13.

Owns document, parsing, normalization, metadata, chunking, document
registration and the indexing workflow. It knows *when* embedding and indexing
must happen but owns neither implementation (§13); it is injected with the
embedding capability owned by AI Retrieval (§15).

Must not know (§12): a concrete embedding model, vector DB SDK, embedding
provider, search engine SDK or product name.

Phase 1 fixes `visibility = public`; ACL filtering is a later phase (§12,
NFR-S03).

Empty in this slice: the indexing pipeline is M2-3, and the parser/chunking
decision (ADR-002) has not been written.
"""

__all__: list[str] = []
