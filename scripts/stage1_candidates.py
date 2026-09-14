"""Frozen implementation inputs, not run records or production choices.

Recording owner: docs/evaluation/run-manifest-spec.md §4.4.
The three configurations below were explicitly selected for Stage 1.
"""
from dataclasses import asdict, dataclass
import hashlib
import json
from types import MappingProxyType


@dataclass(frozen=True)
class Candidate:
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

    @property
    def tokenizer_revision(self):
        return self.revision

    def validate(self):
        # Fail closed on accidental edits/overrides of the selected configurations.
        if CANDIDATES.get(self.candidate_id) != self:
            raise ValueError("configuration differs from the frozen Stage 1 candidate")

    def identity(self):
        # Configuration identity only; this is NOT a benchmark result serializer.
        raw = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()


CANDIDATES = MappingProxyType({c.candidate_id: c for c in (
    Candidate("bge-m3", "BAAI/bge-m3",
              "5617a9f61b028005a4858fdac845db406aefb181", "", "cls", 1024),
    Candidate("qwen3-embedding-0-6b", "Qwen/Qwen3-Embedding-0.6B",
              "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3",
              "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:",
              "last", 1024, padding_side="left"),
    Candidate("kanana-nano-2-1b-embedding", "kakaocorp/kanana-nano-2.1b-embedding",
              "32c1bcca1456e32614f23095f8489f2b2a6153f3",
              "Instruct: Given a question, retrieve passages that answer the question\nQuery: ",
              "mean_without_instruction", 1792, strip_input=True, trust_remote_code=True),
)})
