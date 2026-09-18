"""LLMPort — §18.

§18 is explicit that this port must not become a God Port: `chat`, `stream`,
`tool_call`, `agent` and `structured_output` are deliberately absent, and the
port stays at the Phase 1 capability — producing text from a prompt.

Streaming in particular is out: PRD §5.1 leaves the streaming mechanism and
protocol to later technical design, and it is not part of the M2 exit criteria.

The provider and model are undecided (System-Architecture §42; no LLM Provider
ADR exists), so nothing about either is encoded here.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

__all__ = ["LLMPort"]


@runtime_checkable
class LLMPort(Protocol):
    def generate(self, prompt: str) -> str:
        """Return the completion for `prompt`.

        A provider or transport failure must surface as
        `dask.errors.SystemFailure(FailedComponent.LLM, ...)`; an adapter must
        never translate it into a domain result (§31).
        """
        ...
