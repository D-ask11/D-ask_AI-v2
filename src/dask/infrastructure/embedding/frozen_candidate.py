"""Frozen embedding candidate configuration — §19 Infrastructure.

The exact preprocessing that Stage 1 screening and the Stage 2 frozen baseline
ranking encoded with. A model *name* is not a retrieval representation: prefix,
pooling, normalization, tokenizer settings and sequence budget decide what the
vectors mean. Reproducing the name while changing any of these would produce a
service whose index is not comparable to any benchmark evidence the repository
holds — and §16's Representation Invariant would be violated silently.

These values are copied from the candidate record in the Stage 2 result
artifacts (`evaluation/results/stage2-*.json`, `computation.candidate.config`)
and must not be "tidied up" for service convenience.

Recording ownership: run-manifest-spec §4.4 owns the recorded form of a
candidate configuration; this module is service configuration, not a run record.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

__all__ = [
    "BGE_M3",
    "FROZEN_CANDIDATES",
    "FrozenEmbeddingCandidate",
    "KANANA_NANO_2_1B",
    "QWEN3_EMBEDDING_0_6B",
]


@dataclass(frozen=True, slots=True)
class FrozenEmbeddingCandidate:
    """One candidate's frozen encoding contract.

    Field meanings follow the Stage 1 implementation exactly:

    `query_prefix` / `document_prefix`
        Prepended verbatim before tokenization. Note the trailing space in the
        Kanana query prefix — it is part of the frozen string.
    `strip_input`
        Whether the *text* is stripped before the prefix is prepended.
    `pooling`
        `cls` / `last` / `mean_without_instruction`. The last one masks off the
        leading instruction tokens before a padding-mask mean, matching the
        model's own helper.
    `max_length`
        A hard budget, never a truncation point: `truncation` is false, so an
        over-long input is an error rather than a silently shortened vector.
    """

    candidate_id: str
    model: str
    revision: str
    query_prefix: str
    pooling: str
    dimension: int
    strip_input: bool = False
    padding_side: str = "right"
    trust_remote_code: bool = False
    max_length: int = 8192
    dtype: str = "float32"
    normalization: str = "l2"
    document_prefix: str = ""
    truncation: bool = False
    add_special_tokens: bool = True
    use_fast: bool = True
    attention_backend: str = "eager"


KANANA_NANO_2_1B = FrozenEmbeddingCandidate(
    candidate_id="kanana-nano-2-1b-embedding",
    model="kakaocorp/kanana-nano-2.1b-embedding",
    revision="32c1bcca1456e32614f23095f8489f2b2a6153f3",
    query_prefix=(
        "Instruct: Given a question, retrieve passages that answer the question\nQuery: "
    ),
    pooling="mean_without_instruction",
    dimension=1792,
    strip_input=True,
    trust_remote_code=True,
)

# The other two Stage 2 candidates, recorded verbatim so that a change under an
# ADR-001 revisit trigger is a configuration change rather than a rewrite.
# ADR-001 §5.1 does not establish an ordering between these two, and neither is
# a default here.
BGE_M3 = FrozenEmbeddingCandidate(
    candidate_id="bge-m3",
    model="BAAI/bge-m3",
    revision="5617a9f61b028005a4858fdac845db406aefb181",
    query_prefix="",
    pooling="cls",
    dimension=1024,
)

QWEN3_EMBEDDING_0_6B = FrozenEmbeddingCandidate(
    candidate_id="qwen3-embedding-0-6b",
    model="Qwen/Qwen3-Embedding-0.6B",
    revision="97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3",
    query_prefix=(
        "Instruct: Given a web search query, retrieve relevant passages that "
        "answer the query\nQuery:"
    ),
    pooling="last",
    dimension=1024,
    padding_side="left",
)

FROZEN_CANDIDATES = MappingProxyType(
    {c.candidate_id: c for c in (BGE_M3, QWEN3_EMBEDDING_0_6B, KANANA_NANO_2_1B)}
)
