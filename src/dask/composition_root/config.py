"""Application settings — NFR-M02 설정과 코드 분리.

NFR-M02 requires experiment-tunable values (chunk size, chunk overlap,
retrieval top-k, prompt version, embedding model, generation model) to stay out
of application logic, and NFR-S04 requires secrets to live in the environment
rather than in the repository.

Scope of this slice: the M2-3 retrieval path needs values for chunk size, top_k
and the embedding model, so they appear here — as **provisional service
baselines**, each injectable and each reversible:

    retrieval_top_k       F-006 lists `top_k` as an Open Decision and no
                          canonical document gives a service value. The
                          benchmark K set {1, 3, 5} is a *protocol* value owned
                          by retrieval-benchmark-plan §3.1 and is not inherited
                          as a production default. The default below is a
                          provisional application choice; callers may override
                          it per request.
    retrieval_mode        `DENSE` (Phase 1 control) by default. `HYBRID`
                          (dense + BM25 → RRF, M4-3) and `HYBRID_RERANK` are the
                          Phase 2 pipelines
                          (`dask.ai.retrieval.service.RetrievalMode`).
                          `HYBRID_RERANK` is accepted here and refused at
                          assembly until a reranker adapter exists, never
                          degraded to a lesser mode.
    retrieval_candidate_depth
                          Phase 2 only: how many documents each hybrid leg
                          retrieves and fusion keeps before `top_k`. Read only
                          by a hybrid mode. DENSE ignores it, so the Phase 1
                          control has no new input. Provisional; see the
                          constant below.
    conversation_context_max_exchanges
                          §42.2's N for F-003 Context Selection. The strategy
                          is decided there; the value is a provisional service
                          baseline recorded in m2-service-baseline §2.9.
    embedding_candidate   ADR-001 (`Accepted`) selects Kanana at a pinned
                          revision as the Phase 1 embedding. The id selects one
                          of the frozen Stage 2 candidates, so a change under an
                          ADR-001 revisit trigger is a configuration change.
    embedding_device      environment, not candidate identity.
    pdftotext / hwp_python
                          the P0-compatible parser's external tools. ADR-002
                          keeps the parser `Proposed`, so these are the P0
                          benchmark control's tools carried into the service.
    parse_timeout_seconds
                          NFR-R02 requires external calls to be bounded and
                          defers the actual number to benchmark evidence, so
                          this is a ceiling that keeps the wait finite rather
                          than a measured budget.
    generation_model      **no default.** §42 lists the LLM Provider as an Open
                          Decision to be settled by candidates → trade-off →
                          PoC/benchmark → ADR, and NFR §15 defers LLM
                          Provider/Model to an ADR as well. NFR-M02 makes this
                          field's job configurability — it does not grant the
                          right to pick a value. No comparison evidence for any
                          provider or model exists in this repository, so an
                          unset variable means "not decided" and no generation
                          adapter can be built.
    generation_max_output_tokens / generation_timeout_seconds
                          NFR-R02: a finite ceiling on the generation call, not
                          a measured budget. These bound *whatever* model is
                          configured and select nothing.
    corpus_manifest_path  **no default.** The corpus manifest whose retained raw
                          sources a chat runtime indexes at start-up
                          (`bootstrap.load_corpus_package`). The index lives in
                          process memory (service baseline §5), so a runtime that
                          answers questions has to load one; which corpus is a
                          deployment's statement, not an application default.
                          Unset is not a start-up failure: there is nothing to
                          load, so the runtime marks the index ready as an empty
                          Knowledge Base (service baseline §2.10). Queries run
                          normally; with no evidence they take the
                          INSUFFICIENT_EVIDENCE path, and documents enter through
                          the Document API.

The generation **API key is deliberately absent**. NFR-S04 requires the secret
to live in the execution environment, and putting it in this dataclass would let
it appear in a repr, a log record or a traceback frame (NFR-S05). The provider
adapter resolves the credential from the environment itself.

Chunk size is **not** here: C0's 800 characters is part of a frozen chunk
identity (`chunk_id` hashes the boundary and ordinal that follow from it), so
exposing it as a tunable would let configuration invalidate every existing
index and every M1 comparison. It moves when ADR-002 decides it.

Prompt version is **not** here either, and for the same reason as chunk size:
`dask.ai.generation.prompt.PROMPT_VERSION` identifies a fixed prompt text, so a
configurable version would let two processes claim one version while sending
different text. The relational database remains absent — still an Open
Decision (§42) and nothing in this slice needs it.

Framework independence: this module must not import FastAPI. Settings are read
from the process environment so that a CLI, a test or a future worker can build
the same object.
"""

from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass

from dask.ai.retrieval.service import RetrievalMode

__all__ = [
    "DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES",
    "DEFAULT_EMBEDDING_CANDIDATE_ID",
    "DEFAULT_GENERATION_MAX_OUTPUT_TOKENS",
    "DEFAULT_GENERATION_TIMEOUT_SECONDS",
    "DEFAULT_PARSE_TIMEOUT_SECONDS",
    "DEFAULT_RETRIEVAL_CANDIDATE_DEPTH",
    "DEFAULT_RETRIEVAL_TOP_K",
    "ENV_PREFIX",
    "Settings",
    "load_settings",
]

ENV_PREFIX = "DASK_"

_LOG_FORMATS = ("json", "text")
_LOG_LEVELS = ("CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG")


# The provisional service default for F-006 `top_k`. Rationale, recorded here
# because no canonical owner holds it: Stage 2 observed every evaluable Golden
# item satisfied by every candidate at K=5 and saturation at that K (ADR-001
# §5.1), so 5 is the narrowest breadth the repository has evidence for that is
# not narrower than any measured point. It is an application choice, reversible
# per request, and it does not make the benchmark K set a production value.
DEFAULT_RETRIEVAL_TOP_K = 5

# Provisional Phase 2 `candidate_depth` (M4-3), recorded in m2-service-baseline
# §2.13. Four times the service `top_k`: deep enough that a document one leg
# ranks well but the other ranks past `top_k` still reaches fusion, and small
# enough that the reranker planned for M4-5 scores a bounded list. The pilot
# corpus has 7 documents, so at 20 the dense leg returns the whole corpus there.
# It must stay below RRF k + 2 (62) for "both legs beat one leg" to hold
# (`dask.ai.retrieval.rrf`). The Phase 2 benchmark measures it (M4-4).
DEFAULT_RETRIEVAL_CANDIDATE_DEPTH = 20

# §42.2 fixes the F-003 strategy (recent completed exchanges, raw turns) and
# leaves N to the service baseline (m2-service-baseline §2.9). The value is the
# smallest one that covers every canonical follow-up example — F-003, UC-002, §9
# and §34 each lean on exactly the immediately preceding exchange — and Invariant
# 5/7 ask for the minimum context that contextualization needs. No multi-turn
# evaluation exists to argue for more, and a longer history gives §34 Case C more
# stale topics to wrongly attach. Provisional and reversible, like `top_k`.
DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES = 1

# The Phase 1 embedding ADR-001 accepted (§6), pinned to the revision in
# `frozen_candidate`. Changes only under an ADR-001 revisit trigger (§9).
DEFAULT_EMBEDDING_CANDIDATE_ID = "kanana-nano-2-1b-embedding"

# NFR-R02 bounds the wait without fixing the value; see config docstring.
DEFAULT_PARSE_TIMEOUT_SECONDS = 120.0

# There is deliberately no `DEFAULT_GENERATION_MODEL`. Choosing a provider and a
# model is an Open Decision owned by an ADR (§42, NFR §15), and this repository
# holds no candidate comparison for either. A default here would make the choice
# by omission, which is the one thing the Open Decision procedure forbids.

# Large enough that a short Korean answer plus its JSON envelope is not truncated
# even when the model reasons before answering — a truncated generation is a
# System Failure, so the ceiling is set to avoid manufacturing one, not to cap
# cost. It is not a measured budget.
DEFAULT_GENERATION_MAX_OUTPUT_TOKENS = 8192

# NFR-R02: a finite ceiling on one generation call. The adapter performs no
# retries, so this is the whole wait.
DEFAULT_GENERATION_TIMEOUT_SECONDS = 60.0

_DEVICES = ("cpu", "cuda")


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime settings this slice actually needs."""

    app_name: str = "d-ask"
    environment: str = "local"
    log_level: str = "INFO"
    log_format: str = "json"
    retrieval_top_k: int = DEFAULT_RETRIEVAL_TOP_K
    retrieval_mode: str = RetrievalMode.DENSE.value
    retrieval_candidate_depth: int = DEFAULT_RETRIEVAL_CANDIDATE_DEPTH
    conversation_context_max_exchanges: int = DEFAULT_CONVERSATION_CONTEXT_MAX_EXCHANGES
    embedding_candidate_id: str = DEFAULT_EMBEDDING_CANDIDATE_ID
    embedding_device: str = "cpu"
    embedding_cache_dir: str | None = None
    embedding_local_files_only: bool = False
    pdftotext_path: str = "pdftotext"
    hwp_python_path: str | None = None
    parse_timeout_seconds: float = DEFAULT_PARSE_TIMEOUT_SECONDS
    generation_model: str | None = None
    generation_max_output_tokens: int = DEFAULT_GENERATION_MAX_OUTPUT_TOKENS
    generation_timeout_seconds: float = DEFAULT_GENERATION_TIMEOUT_SECONDS
    corpus_manifest_path: str | None = None

    def __post_init__(self) -> None:
        if not self.app_name.strip() or not self.environment.strip():
            raise ValueError("app_name and environment must be non-empty")
        if self.log_level not in _LOG_LEVELS:
            raise ValueError(f"log_level must be one of {_LOG_LEVELS}")
        if self.log_format not in _LOG_FORMATS:
            raise ValueError(f"log_format must be one of {_LOG_FORMATS}")
        if self.retrieval_top_k < 1:
            raise ValueError("retrieval_top_k must be positive")
        if self.retrieval_mode not in tuple(RetrievalMode):
            raise ValueError(f"retrieval_mode must be one of {[m.value for m in RetrievalMode]}")
        # `candidate_depth >= top_k` is checked where a hybrid mode is assembled
        # (`RetrievalService`), not here: DENSE never reads this value, and a
        # DENSE deployment with a large top_k must not fail on it.
        if self.retrieval_candidate_depth < 1:
            raise ValueError("retrieval_candidate_depth must be positive")
        # Zero would switch F-003 off by configuration, which §42.2 does not offer.
        if self.conversation_context_max_exchanges < 1:
            raise ValueError("conversation_context_max_exchanges must be positive")
        if not self.embedding_candidate_id.strip():
            raise ValueError("embedding_candidate_id must be non-empty")
        if self.embedding_device not in _DEVICES:
            raise ValueError(f"embedding_device must be one of {_DEVICES}")
        if not self.pdftotext_path.strip():
            raise ValueError("pdftotext_path must be non-empty")
        # Finite: NFR-R02 requires a bounded wait, and NaN/infinity would pass
        # a bare `<= 0` check only to crash inside `subprocess.run`.
        if not math.isfinite(self.parse_timeout_seconds) or self.parse_timeout_seconds <= 0:
            raise ValueError("parse_timeout_seconds must be a finite positive number")
        # `None` means undecided, which is the default state. An explicitly
        # blank value is a misconfiguration, not a decision.
        if self.generation_model is not None and not self.generation_model.strip():
            raise ValueError("generation_model must be null or non-empty")
        if self.generation_max_output_tokens < 1:
            raise ValueError("generation_max_output_tokens must be positive")
        if (
            not math.isfinite(self.generation_timeout_seconds)
            or self.generation_timeout_seconds <= 0
        ):
            raise ValueError("generation_timeout_seconds must be a finite positive number")
        if self.corpus_manifest_path is not None and not self.corpus_manifest_path.strip():
            raise ValueError("corpus_manifest_path must be null or non-empty")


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

    def integer(name: str, fallback: int) -> int:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        try:
            return int(raw)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be an integer") from exc

    def number(name: str, fallback: float) -> float:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        try:
            return float(raw)
        except ValueError as exc:
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be a number") from exc

    def flag(name: str, fallback: bool) -> bool:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        normalized = raw.strip().lower()
        if normalized not in ("true", "false", "1", "0"):
            raise ValueError(f"{ENV_PREFIX}{name.upper()} must be true or false")
        return normalized in ("true", "1")

    def optional(name: str, fallback: str | None) -> str | None:
        raw = source.get(ENV_PREFIX + name.upper())
        if raw is None:
            return fallback
        # An explicitly empty variable means "unset", so a deployment can clear
        # an inherited value without the process falling back to a default.
        return raw or None

    return Settings(
        app_name=value("app_name", defaults.app_name),
        environment=value("environment", defaults.environment),
        log_level=value("log_level", defaults.log_level).upper(),
        log_format=value("log_format", defaults.log_format).lower(),
        retrieval_top_k=integer("retrieval_top_k", defaults.retrieval_top_k),
        retrieval_mode=value("retrieval_mode", defaults.retrieval_mode).upper(),
        retrieval_candidate_depth=integer(
            "retrieval_candidate_depth", defaults.retrieval_candidate_depth
        ),
        conversation_context_max_exchanges=integer(
            "conversation_context_max_exchanges",
            defaults.conversation_context_max_exchanges,
        ),
        embedding_candidate_id=value(
            "embedding_candidate_id", defaults.embedding_candidate_id
        ),
        embedding_device=value("embedding_device", defaults.embedding_device).lower(),
        embedding_cache_dir=optional("embedding_cache_dir", defaults.embedding_cache_dir),
        embedding_local_files_only=flag(
            "embedding_local_files_only", defaults.embedding_local_files_only
        ),
        pdftotext_path=value("pdftotext_path", defaults.pdftotext_path),
        hwp_python_path=optional("hwp_python_path", defaults.hwp_python_path),
        parse_timeout_seconds=number(
            "parse_timeout_seconds", defaults.parse_timeout_seconds
        ),
        generation_model=optional("generation_model", defaults.generation_model),
        generation_max_output_tokens=integer(
            "generation_max_output_tokens", defaults.generation_max_output_tokens
        ),
        generation_timeout_seconds=number(
            "generation_timeout_seconds", defaults.generation_timeout_seconds
        ),
        corpus_manifest_path=optional(
            "corpus_manifest_path", defaults.corpus_manifest_path
        ),
    )
