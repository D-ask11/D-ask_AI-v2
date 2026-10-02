"""BGE cross-encoder reranker adapter — §19 Infrastructure, §22.1 (M4-6).

Implements `RerankerPort` over `BAAI/bge-reranker-v2-m3` at the revision M4-5
selected (`docs/evaluation/m4-5-reranker-candidate-selection.md` §14). The
selection is a smoke-based candidate choice, not an adoption: M4-7 measures
HYBRID_RERANK in the final benchmark, and whether it is used in production is
decided by M4-8 / ADR-004. The model and
revision are therefore pinned constants here rather than settings, as an
embedding candidate's are in `frozen_candidate`, so configuration cannot select
a reranker that no evidence covers.

The inference path is the one M4-5 measured: the model card's standard
`AutoModelForSequenceClassification` cross-encoder, `[query, passage]` pairs,
one padded batch per call, fp16 on CUDA, and the raw classification logit as the
score (higher is more relevant; no sigmoid, no normalization). The input is the
query and the representative passage text only — no title, document id, date or
instruction — because M4-7 compares exactly that contract.

What the adapter does **not** do (`dask.ai.ports.rerank`): drop, add, reorder
or substitute candidates, or break ties. It returns one score per passage, in
input order, as plain Python floats; ordering stays in `RetrievalService`.

Sequence budget: `MAX_LENGTH` is the M4-5 cap (2048 tokens) on one
query + passage pair, and it is a hard budget, never a truncation point. It is
checked by a preflight before any tensor is built: the query is measured alone
(plus the pair's special tokens, from the tokenizer's own
`num_special_tokens_to_add`), then each pair is encoded to plain token lists —
no tensors, no padding, no truncation — and only if every pair fits is the
padded tensor batch built and the model run. It is not the public query limit
(`POST /chat`, 1000 code points, `dask.api.v1.schemas.QUERY_MAX_LENGTH`), which
the API enforces before retrieval; that limit is model-independent and cannot
by itself guarantee this budget. M4-5 truncated at 2048 and asserted that no
pair was cut; refusing over-long pairs keeps every input M4-5 measured
byte-identical while never scoring text the evidence does not contain. A C0
passage is at most 800 characters, which the snapshot tokenizer turns into at
most 406 tokens on the pilot corpus and at most about one token per character
on the adversarial strings checked (characters that NFKC expands can exceed
that, and are caught by the same check). Under the 1000-code-point public
query limit, a pair of ordinary text therefore stays within the budget; what
can still exceed it is compatibility characters that NFKC expands (U+FDFA
becomes 18 characters), and a caller that bypasses the API.

Failures follow `dask.infrastructure.embedding.transformers_adapter`: every
load, tokenizer, device and inference fault, and every malformed output, is a
`SystemFailure` attributed to the external provider, raised `from None` with the
exception's type name only (NFR-S05). An invalid score never reaches the
service. There is no device or dtype fallback: CUDA that is unavailable, or a
revision missing from an offline cache, fails start-up.

Concurrency: the chat route is a plain `def` (FastAPI's thread pool), so one
adapter can be called from several threads. A fast tokenizer's padding is
configured on its shared native object, and one GPU runs one forward at a time
anyway, so a call holds the instance lock for tokenization and inference. The
adapter never changes the model's mode, device or the tokenizer after
construction.
"""

from __future__ import annotations

import math
import threading
from collections.abc import Sequence
from pathlib import Path

from dask.errors import FailedComponent, SystemFailure

__all__ = [
    "DEVICE",
    "DTYPE",
    "MAX_LENGTH",
    "MODEL_ID",
    "MODEL_REVISION",
    "TransformersBgeReranker",
]

# M4-5 §14: the selected model at its full commit SHA. Never `main`.
MODEL_ID = "BAAI/bge-reranker-v2-m3"
MODEL_REVISION = "953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e"
# M4-5 §7: the measured condition. fp16 is explicit so the dtype never follows
# the checkpoint (stored as float32) or a library default.
DEVICE = "cuda"
DTYPE = "float16"
MAX_LENGTH = 2048

# What the pinned snapshot is: a one-logit XLM-R classification head.
_ARCHITECTURE = "XLMRobertaForSequenceClassification"
_INPUTS = ("input_ids", "attention_mask")


def _provider_failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.EXTERNAL_PROVIDER, message)


class TransformersBgeReranker:
    """A `RerankerPort` bound to the pinned BGE cross-encoder.

    The tokenizer and model may be injected, which keeps the scoring contract
    unit-testable without loading 568M parameters; `load()` is the path that
    resolves the real pinned snapshot.
    """

    def __init__(self, tokenizer: object, model: object, *, device: str = DEVICE) -> None:
        self._tokenizer = tokenizer
        try:
            self._model = model.eval()
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - provider objects are provider failures
            raise _provider_failure(
                f"cannot prepare the reranker model: {type(exc).__name__}"
            ) from None
        self._device = device
        self._lock = threading.Lock()

    @property
    def device(self) -> str:
        return self._device

    @classmethod
    def load(
        cls, *, cache_dir: str | None = None, local_files_only: bool = False
    ) -> TransformersBgeReranker:
        """Resolve the pinned snapshot on CUDA in fp16, or fail.

        The snapshot directory is resolved explicitly and loaded by path, as the
        embedding adapter does, so the files are those of `MODEL_REVISION` and
        nothing the Hub currently serves. `HF_HUB_OFFLINE` is honoured by the
        Hub client itself; a revision missing from the cache is a failure, never
        another revision.
        """
        try:
            import torch
            from huggingface_hub import snapshot_download
            from transformers import AutoModelForSequenceClassification, AutoTokenizer
        except Exception as exc:  # noqa: BLE001 - a native library can fail to load (OSError)
            raise _provider_failure(
                "cannot import the reranker runtime (torch/transformers/huggingface_hub): "
                f"{type(exc).__name__}"
            ) from None
        try:
            cuda_available = bool(torch.cuda.is_available())
        except Exception as exc:  # noqa: BLE001 - torch probes the native CUDA runtime
            raise _provider_failure(
                f"cannot inspect CUDA availability: {type(exc).__name__}"
            ) from None
        if not cuda_available:
            # No CPU fallback: fp16 on CPU is a condition M4-5 never measured.
            raise _provider_failure("the reranker requires CUDA, which is unavailable")
        try:
            snapshot = Path(
                snapshot_download(
                    MODEL_ID,
                    revision=MODEL_REVISION,
                    cache_dir=cache_dir,
                    local_files_only=local_files_only,
                )
            )
        except Exception as exc:  # noqa: BLE001 - hub errors are provider failures
            raise _provider_failure(
                f"cannot resolve {MODEL_ID}@{MODEL_REVISION}: {type(exc).__name__}"
            ) from None
        if snapshot.name != MODEL_REVISION:
            raise _provider_failure("snapshot path does not identify the pinned revision")
        try:
            tokenizer = AutoTokenizer.from_pretrained(
                str(snapshot), local_files_only=True, trust_remote_code=False
            )
            model = AutoModelForSequenceClassification.from_pretrained(
                str(snapshot),
                local_files_only=True,
                trust_remote_code=False,
                dtype=getattr(torch, DTYPE),
            ).to(DEVICE)
            identity = (
                bool(tokenizer.is_fast),
                type(model).__name__,
                int(model.config.num_labels),
                {parameter.dtype for parameter in model.parameters()},
            )
        except Exception as exc:  # noqa: BLE001 - load errors are provider failures
            raise _provider_failure(f"cannot load {MODEL_ID}: {type(exc).__name__}") from None
        if identity[:3] != (True, _ARCHITECTURE, 1) or identity[3] != {getattr(torch, DTYPE)}:
            raise _provider_failure(
                "the loaded reranker is not the pinned fast-tokenizer, single-logit, "
                f"{DTYPE} {_ARCHITECTURE}"
            )
        return cls(tokenizer, model, device=DEVICE)

    # ----------------------------------------------------------------- port

    def score(self, query: str, passages: Sequence[str]) -> tuple[float, ...]:
        """One raw logit per passage, in input order; higher is more relevant."""
        texts = tuple(passages)
        if not texts:
            return ()
        # The service only ever sends a non-blank query and non-blank passages
        # (`AIInput`, `RetrievalCandidate`); anything else is refused, not scored.
        if not isinstance(query, str) or not query.strip():
            raise _provider_failure("cannot rerank for an empty query")
        if not all(isinstance(text, str) and text.strip() for text in texts):
            raise _provider_failure("cannot rerank an empty passage")
        with self._lock:
            logits = self._infer(query, texts)
        return self._scores(logits, len(texts))

    def _infer(self, query: str, texts: tuple[str, ...]):
        pairs = [[query, text] for text in texts]
        longest = self._preflight(query, pairs)
        try:
            encoded = self._tokenizer(
                pairs, padding=True, truncation=False, return_tensors="pt"
            )
            batch = {key: encoded[key] for key in _INPUTS}
            # Padded to the longest pair: the width is what the preflight measured.
            width = int(batch["input_ids"].shape[-1])
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - tokenizer faults are provider failures
            raise _provider_failure(f"reranker tokenization failed: {type(exc).__name__}") from None
        if width != longest:
            raise _provider_failure(
                f"the tokenizer padded to {width} tokens, but the longest pair has {longest}"
            )
        try:
            import torch

            with torch.inference_mode():
                output = self._model(
                    **{key: value.to(self._device) for key, value in batch.items()},
                    return_dict=True,
                )
                return output.logits.float().cpu()
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - inference faults (incl. CUDA OOM)
            raise _provider_failure(f"reranker inference failed: {type(exc).__name__}") from None

    def _preflight(self, query: str, pairs: list[list[str]]) -> int:
        """Every pair's exact token count, checked before any tensor exists.

        Uses only the tokenizer's own API and never returns tensors, pads or
        truncates. The query is measured once first, so a query that cannot fit
        beside any passage is refused without being encoded once per passage.
        Returns the longest pair's length.
        """
        try:
            specials = int(self._tokenizer.num_special_tokens_to_add(pair=True))
            alone = len(self._tokenizer(query, add_special_tokens=False)["input_ids"])
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - tokenizer faults are provider failures
            raise _provider_failure(f"reranker tokenization failed: {type(exc).__name__}") from None
        if alone + specials > MAX_LENGTH:
            raise _provider_failure(
                f"token overflow: the query alone needs {alone + specials} > {MAX_LENGTH}"
            )
        try:
            lengths = [
                len(ids)
                for ids in self._tokenizer(pairs, padding=False, truncation=False)["input_ids"]
            ]
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - tokenizer faults are provider failures
            raise _provider_failure(f"reranker tokenization failed: {type(exc).__name__}") from None
        if len(lengths) != len(pairs):
            raise _provider_failure("the tokenizer did not encode one sequence per pair")
        longest = max(lengths)
        if longest > MAX_LENGTH:
            raise _provider_failure(f"token overflow: {longest} > {MAX_LENGTH}")
        return longest

    @staticmethod
    def _scores(logits: object, count: int) -> tuple[float, ...]:
        """Exactly `count` finite Python floats, or a provider failure."""
        try:
            shape = tuple(logits.shape)
            values = logits.reshape(-1).tolist() if shape == (count, 1) else None
        except Exception as exc:  # noqa: BLE001 - output conversion faults are provider failures
            raise _provider_failure(
                f"reranker output conversion failed: {type(exc).__name__}"
            ) from None
        if values is None:
            raise _provider_failure(
                f"the reranker returned logits of shape {shape} for {count} passages"
            )
        scores = []
        for value in values:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise _provider_failure("the reranker returned a non-real score")
            if not math.isfinite(value):
                raise _provider_failure("the reranker returned a non-finite score")
            scores.append(float(value))
        return tuple(scores)
