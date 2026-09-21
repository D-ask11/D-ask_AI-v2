"""Infrastructure — §19 / §20.

The only place concrete technology lives: persistence, embedding, search, llm
and parser adapters. Adapters implement the `dask.ai.ports` protocols and
depend inward on them (§20, Invariant 15). No inner module may import this one.

Every adapter here is a **provisional service baseline**, not a technology
adoption, so that the application path can run before the ADRs close
(retrieval-benchmark-plan §5.1). The first three reproduce the observable
behaviour of an M1 benchmark control; the fourth has no M1 counterpart, because
M1 measured retrieval only.

    parsing/p0_compatible          P0-compatible  (ADR-002 unwritten)
    embedding/transformers_adapter Stage 2 leading candidate (ADR-001 Proposed)
    search/in_memory_exact         S0-compatible  (ADR-003 Proposed)
    llm/openai_responses           external provider API (no LLM ADR; §42 open)

The M1 implementations under `scripts/` remain frozen: they are not imported,
moved or modified, and no adapter calls an evaluation runner.

No persistence adapter exists yet — the relational database is still an Open
Decision (§42).
"""

__all__: list[str] = []
