"""AI Generation — §14.

Owns context construction, grounded generation, the insufficient-evidence
response path and internal citation.

    prompt.py    the versioned grounded prompt (F-007, NFR-AI01)
    parsing.py   provider-output validation against this execution's evidence
    service.py   the two §30 response paths, and Citation construction
    response.py  Citation and ResponseResult (§25, §30)

The LLM provider and model are still Open Decisions (System-Architecture §42) and
no adapter lives here: generation reaches a provider only through
`dask.ai.ports.LLMPort`, and the provisional adapter sits in
`dask.infrastructure.llm`. What the application currently runs with is recorded
in `docs/m2-service-baseline.md`.
"""

__all__: list[str] = []
