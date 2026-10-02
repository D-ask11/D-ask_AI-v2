"""Infrastructure — §19 / §20.

The only place concrete technology lives: persistence, embedding, search, llm
and parser adapters. Adapters implement the `dask.ai.ports` protocols and
depend inward on them (§20, Invariant 15). No inner module may import this one.

Apart from the embedding model, which ADR-001 accepted, every adapter here is
a **provisional service baseline**, not a technology adoption, so that the
application path can run before the ADRs close (retrieval-benchmark-plan §5.1).
The first three reproduce the observable behaviour of an M1 benchmark control;
the fourth has no M1 counterpart, because M1 measured retrieval only.

    parsing/p0_compatible          P0-compatible  (ADR-002 parser Proposed)
    embedding/transformers_adapter Kanana, pinned revision (ADR-001 Accepted)
    search/in_memory_exact         S0-compatible  (ADR-003 Proposed)
    llm/openai_responses           external provider API (no LLM ADR; §42 open)
    reranking/transformers_bge     HYBRID_RERANK only; M4-5 candidate, pinned
                                   revision (Phase 2; measured in M4-7, adoption
                                   owned by M4-8 / ADR-004)

The M1 implementations under `scripts/` remain frozen: they are not imported,
moved or modified, and no adapter calls an evaluation runner.

No persistence adapter exists yet — the relational database is still an Open
Decision (§42).
"""

__all__: list[str] = []
