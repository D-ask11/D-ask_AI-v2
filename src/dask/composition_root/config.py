"""Application settings — NFR-M02 설정과 코드 분리.

NFR-M02 requires experiment-tunable values (chunk size, chunk overlap,
retrieval top-k, prompt version, embedding model, generation model) to stay out
of application logic, and NFR-S04 requires secrets to live in the environment
rather than in the repository.

Scope of this slice: **none of those experiment values appear here.** Every one
of them is still an Open Decision — embedding baseline (ADR-001 `Proposed`),
generation provider/model, top_k (F-006), prompt version, relational database
(§42) — and giving any of them a default here would silently create a
production adoption that no ADR made. They are added when each decision is
recorded, not before.

Framework independence: this module must not import FastAPI. Settings are read
from the process environment so that a CLI, a test or a future worker can build
the same object.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

__all__ = ["ENV_PREFIX", "Settings", "load_settings"]

ENV_PREFIX = "DASK_"

_LOG_FORMATS = ("json", "text")
_LOG_LEVELS = ("CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG")


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime settings this slice actually needs."""

    app_name: str = "d-ask"
    environment: str = "local"
    log_level: str = "INFO"
    log_format: str = "json"

    def __post_init__(self) -> None:
        if not self.app_name.strip() or not self.environment.strip():
            raise ValueError("app_name and environment must be non-empty")
        if self.log_level not in _LOG_LEVELS:
            raise ValueError(f"log_level must be one of {_LOG_LEVELS}")
        if self.log_format not in _LOG_FORMATS:
            raise ValueError(f"log_format must be one of {_LOG_FORMATS}")


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Build `Settings` from `DASK_*` environment variables.

    An unset variable falls back to the dataclass default; an invalid value is
    rejected here rather than at first use, so a misconfigured process fails at
    startup instead of mid-request.
    """
    source = os.environ if environ is None else environ
    defaults = Settings()

    def value(name: str, fallback: str) -> str:
        return source.get(ENV_PREFIX + name.upper(), fallback)

    return Settings(
        app_name=value("app_name", defaults.app_name),
        environment=value("environment", defaults.environment),
        log_level=value("log_level", defaults.log_level).upper(),
        log_format=value("log_format", defaults.log_format).lower(),
    )
