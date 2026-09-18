"""Conversation module — §6.

Owns conversation creation/lookup, message storage/lookup, message ordering and
conversation ownership.

Must not know (§6): retrieval, embedding, vector search, LLM, prompt, citation
or evidence sufficiency. It also never hands its domain objects to AI
(Invariant 4) — Application converts them into `dask.ai.input.AIInput`.

Persistence is not in this slice: the relational database is undecided
(System-Architecture §42 / §41 item 5) and ADR-003 §2.2 warns that choosing
Postgres couples the search-store decision. Only the domain model is defined.
"""

__all__: list[str] = []
