"""AI module — logic that changes for AI-quality reasons (§14).

Owns query contextualization, retrieval, embedding capability, evidence
sufficiency, grounded generation, citation and evaluation. It must not know a
concrete vector store, LLM SDK or embedding provider (§13, §19): those sit
behind `dask.ai.ports` and are implemented in `dask.infrastructure`.

`dask.ai` also never receives a `Conversation` domain object (§7, Invariant 4);
Application converts it into the `AIInput` DTO defined in `dask.ai.input`.
"""

__all__: list[str] = []
