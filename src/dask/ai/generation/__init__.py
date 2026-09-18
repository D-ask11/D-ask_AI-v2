"""AI Generation — §14.

Owns context construction, grounded generation, the insufficient-evidence
response path and internal citation. The LLM provider/model, prompt and
generation parameters are not decided (System-Architecture §42) and no adapter
lives here: generation reaches a provider only through `dask.ai.ports.LLMPort`.
"""

__all__: list[str] = []
