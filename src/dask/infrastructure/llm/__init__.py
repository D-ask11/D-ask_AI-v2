"""LLM provider adapters — §19 Infrastructure.

The provider is a **provisional service baseline**, not an adoption: no LLM
Provider ADR exists and System-Architecture §42 still lists the LLM Provider as
an Open Decision. `docs/m2-service-baseline.md` records what the M2 application
currently uses and why, on the same terms as the parser, chunker, embedding and
search-store baselines.

PRD §Phase 3 is what makes an external API the right shape for Phase 1: it
describes Phase 3 as moving "외부 LLM API에 의존하던 생성 계층" onto school GPUs,
so Phase 1 depends on an external API and local serving is explicitly later
work. Nothing here anticipates a serving engine.

Every adapter implements `dask.ai.ports.LLMPort` and depends inward on it
(§20, Invariant 15). Provider SDK types never cross that boundary.
"""

__all__: list[str] = []
