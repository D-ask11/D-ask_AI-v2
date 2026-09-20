"""Infrastructure — §19 / §20.

The only place concrete technology lives: persistence, embedding, search, llm
and parser adapters. Adapters implement the `dask.ai.ports` protocols and
depend inward on them (§20, Invariant 15). No inner module may import this one.

The M2-3 slice adds three adapters. Every one of them is a **provisional
service baseline**, not a technology adoption: each reproduces the observable
behaviour of an M1 benchmark control so that the application path can run
before the ADRs close (retrieval-benchmark-plan §5.1).

    parsing/p0_compatible          P0-compatible  (ADR-002 unwritten)
    embedding/transformers_adapter Stage 2 leading candidate (ADR-001 Proposed)
    search/in_memory_exact         S0-compatible  (ADR-003 Proposed)

The M1 implementations under `scripts/` remain frozen: they are not imported,
moved or modified, and no adapter calls an evaluation runner.

No LLM or persistence adapter exists yet — generation is M2-4 and the
relational database is still an Open Decision (§42).
"""

__all__: list[str] = []
