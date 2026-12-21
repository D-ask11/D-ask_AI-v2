"""Transformers embedding adapter — §19 Infrastructure, §15/§16.

Implements `EmbeddingPort` over a pinned Hugging Face snapshot, reproducing the
frozen Stage 1/Stage 2 preprocessing of a `FrozenEmbeddingCandidate` exactly.

Why exactness matters here more than anywhere else: §16's Representation
Invariant requires document indexing and query retrieval to share a *compatible
retrieval representation space*. That space is defined by the whole encoding
pipeline, not by the model id. If this adapter silently truncated, batched with
different padding semantics, skipped the instruction masking or normalized
differently, it would still load "the same model" while producing vectors that
no Stage 2 evidence says anything about.

Model selection status: ADR-001 (`Accepted`) selects
`kakaocorp/kanana-nano-2.1b-embedding` at a pinned revision for Phase 1. This
adapter is not specific to it: the candidate is injected, so a change under an
ADR-001 revisit trigger is a configuration change.

Batch-one encoding: `embed_documents` loops rather than batching. Stage 1/2
encoded one text at a time, and padded batching changes the arithmetic of mean
pooling and last-token selection enough to be a different frozen contract.
Indexing throughput is the price; comparability is what it buys.

Failures are System Failures attributed to the external provider (§31/§32); a
model that cannot load or encode never degrades into an empty or zero vector.
Every path that touches the tokenizer, the tensors or the model is mapped, so
no raw `transformers`/`torch` exception escapes the adapter unattributed.

Every such raise uses `from None` and keeps only the exception's **type name**
(NFR-S05), for the reason `dask.infrastructure.llm.openai_responses` states: a
library message can echo input text, a local path or a Hub response, and
`dask.api.errors` logs a `SystemFailure` with `exc_info`, so a chained cause or
a copied `str(exc)` would put it in the log.

Timeout (NFR-R02), honestly stated: snapshot resolution is bounded by the Hub
client's own network timeouts, but a single forward pass is **not**
interruptible from the calling thread — `torch` offers no cancellation for it.
This adapter therefore bounds what it can (input size, via `max_length`, which
is what makes a single pass's cost predictable) and does not pretend to bound
what it cannot. Enforcing a wall-clock budget on inference needs process- or
request-level cancellation, which Phase 1 has no owner for; it is recorded as a
known limitation in `docs/m2-service-baseline.md` rather than faked here.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from dask.ai.ports.embedding import Vector
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.embedding.frozen_candidate import (
    KANANA_NANO_2_1B,
    FrozenEmbeddingCandidate,
)

__all__ = ["TransformersEmbeddingAdapter"]

_DEVICES = ("cpu", "cuda", "mps")


def _provider_failure(message: str) -> SystemFailure:
    return SystemFailure(FailedComponent.EXTERNAL_PROVIDER, message)


class TransformersEmbeddingAdapter:
    """An `EmbeddingPort` bound to one frozen candidate configuration.

    The tokenizer and model may be injected, which keeps the encoding contract
    unit-testable without a multi-gigabyte download; `load()` is the path that
    resolves a real pinned snapshot.
    """

    def __init__(
        self,
        candidate: FrozenEmbeddingCandidate,
        tokenizer: object,
        model: object,
        *,
        device: str = "cpu",
    ) -> None:
        self._candidate = candidate
        self._tokenizer = tokenizer
        try:
            # Padding side is part of the frozen configuration even at batch
            # size one, because it decides which token `last` pooling selects.
            self._tokenizer.padding_side = candidate.padding_side
            self._model = model.eval()
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - provider objects are provider failures
            raise _provider_failure(
                f"cannot prepare the embedding model: {type(exc).__name__}"
            ) from None
        self._device = device

    @property
    def candidate(self) -> FrozenEmbeddingCandidate:
        return self._candidate

    @property
    def dimension(self) -> int:
        return self._candidate.dimension

    @property
    def device(self) -> str:
        return self._device

    @classmethod
    def load(
        cls,
        candidate: FrozenEmbeddingCandidate = KANANA_NANO_2_1B,
        *,
        device: str = "cpu",
        cache_dir: str | None = None,
        local_files_only: bool = False,
    ) -> TransformersEmbeddingAdapter:
        """Resolve the pinned snapshot and build the adapter.

        The snapshot directory is resolved explicitly and the model is loaded
        from that path rather than from the Hub id. For a `trust_remote_code`
        candidate this is essential: the model's own code reads
        `config._name_or_path` to build its nested tokenizer, and a moving Hub
        id there would silently resolve to whatever the Hub currently serves
        instead of the pinned revision.
        """
        if device not in _DEVICES:
            # No automatic fallback: a run that quietly lands on CPU after CUDA
            # was requested is a different latency profile reported as success.
            raise ValueError(f"device must be one of {_DEVICES}; no automatic fallback")
        try:
            import torch
            from huggingface_hub import snapshot_download
            from transformers import AutoModel, AutoTokenizer
        except Exception as exc:  # noqa: BLE001 - a native library can fail to load (OSError)
            raise _provider_failure(
                "cannot import the embedding runtime (torch/transformers/huggingface_hub): "
                f"{type(exc).__name__}"
            ) from None
        if device == "cuda":
            try:
                cuda_available = bool(torch.cuda.is_available())
            except Exception as exc:  # noqa: BLE001 - torch probes the native CUDA runtime
                raise _provider_failure(
                    f"cannot inspect CUDA availability: {type(exc).__name__}"
                ) from None
            if not cuda_available:
                raise _provider_failure("CUDA was requested but is unavailable")
        if device == "mps":
            # Same rule as CUDA: an explicit request that cannot be met fails; it never
            # lands on CPU. Apple GPU is a different latency profile, chosen by the environment.
            try:
                mps_available = bool(torch.backends.mps.is_available())
            except Exception as exc:  # noqa: BLE001 - torch probes the native Metal runtime
                raise _provider_failure(
                    f"cannot inspect MPS availability: {type(exc).__name__}"
                ) from None
            if not mps_available:
                raise _provider_failure("MPS was requested but is unavailable")
        try:
            snapshot = Path(
                snapshot_download(
                    candidate.model,
                    revision=candidate.revision,
                    cache_dir=cache_dir,
                    local_files_only=local_files_only,
                )
            )
        except Exception as exc:  # noqa: BLE001 - hub errors are provider failures
            raise _provider_failure(
                f"cannot resolve {candidate.model}@{candidate.revision}: {type(exc).__name__}"
            ) from None
        if snapshot.name != candidate.revision:
            raise _provider_failure("snapshot path does not identify the frozen revision")
        try:
            model = AutoModel.from_pretrained(
                str(snapshot),
                local_files_only=True,
                trust_remote_code=candidate.trust_remote_code,
                dtype=torch.float32,
                attn_implementation=candidate.attention_backend,
            ).to(device)
            if candidate.trust_remote_code:
                # The official constructor also sets pad_token = eos_token.
                tokenizer = model.tokenizer
            else:
                tokenizer = AutoTokenizer.from_pretrained(
                    str(snapshot),
                    local_files_only=True,
                    use_fast=candidate.use_fast,
                    trust_remote_code=False,
                )
        except Exception as exc:  # noqa: BLE001 - load errors are provider failures
            raise _provider_failure(
                f"cannot load {candidate.model}: {type(exc).__name__}"
            ) from None
        try:
            is_fast = bool(tokenizer.is_fast)
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - provider objects are provider failures
            raise _provider_failure(f"cannot inspect the tokenizer: {type(exc).__name__}") from None
        if not is_fast:
            raise _provider_failure("the frozen encoding requires the snapshot's fast tokenizer")
        return cls(candidate, tokenizer, model, device=device)

    # ------------------------------------------------------------- encoding

    def prepare(self, text: str, *, query: bool) -> tuple[dict, int]:
        """Format and tokenize one input. No inference happens here."""
        if not isinstance(text, str) or not text.strip():
            raise _provider_failure("cannot embed empty text")
        candidate = self._candidate
        content = text.strip() if candidate.strip_input else text
        prefix = candidate.query_prefix if query else candidate.document_prefix
        try:
            tokens = self._tokenizer(
                prefix + content,
                add_special_tokens=candidate.add_special_tokens,
                truncation=candidate.truncation,
                padding=False,
                return_attention_mask=True,
                return_token_type_ids=False,
            )
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - tokenizer faults are provider failures
            raise _provider_failure(f"tokenization failed: {type(exc).__name__}") from None
        try:
            # A tokenizer that omits a key or returns a non-sequence is an
            # adapter-contract failure, not a caller error; reading the payload
            # outside the mapping would leak a bare KeyError/TypeError.
            input_ids = tokens["input_ids"]
            attention_mask = tokens["attention_mask"]
            length = len(input_ids)
            has_unmasked = any(attention_mask)
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - malformed payloads are provider failures
            raise _provider_failure(f"malformed tokenizer output: {type(exc).__name__}") from None
        if length > candidate.max_length:
            # Truncating instead would index a chunk while silently dropping
            # its tail, so the store would hold a vector for text it does not
            # contain.
            raise _provider_failure(f"token overflow: {length} > {candidate.max_length}")
        if length == 0 or not has_unmasked:
            raise _provider_failure("empty token sequence")
        instruction_length = 0
        if query and candidate.pooling == "mean_without_instruction":
            try:
                instruction_length = len(
                    self._tokenizer.encode(
                        prefix.strip(), add_special_tokens=True, truncation=False
                    )
                )
            except SystemFailure:
                raise
            except Exception as exc:  # noqa: BLE001 - tokenizer faults are provider failures
                raise _provider_failure(
                    f"instruction tokenization failed: {type(exc).__name__}"
                ) from None
        return tokens, instruction_length

    def _pool(self, hidden: object, attention_mask: object, instruction_length: int) -> object:
        import torch

        candidate = self._candidate
        if (
            hidden.ndim != 3
            or hidden.shape[0] != 1
            or hidden.shape[2] != candidate.dimension
            or attention_mask.shape != hidden.shape[:2]
        ):
            raise _provider_failure("unexpected token embedding shape")
        positions = torch.nonzero(attention_mask[0], as_tuple=False).flatten()
        if positions.numel() == 0:
            raise _provider_failure("no unmasked tokens")
        if candidate.pooling == "cls":
            return hidden[0, positions[0]]
        if candidate.pooling == "last":
            return hidden[0, positions[-1]]
        if candidate.pooling != "mean_without_instruction":
            raise _provider_failure(f"unsupported pooling: {candidate.pooling}")
        # Exact helper semantics: drop tokenizer.encode(instruction) length from
        # the front, then take the padding-mask mean. Batch size is one.
        mask = attention_mask.clone()
        mask[:, :instruction_length] = 0
        count = mask.sum()
        if count.item() == 0:
            raise _provider_failure("no tokens remain after instruction masking")
        return (hidden * mask.unsqueeze(-1).float()).sum(dim=1)[0] / count.float()

    def _embed(self, text: str, *, query: bool):
        try:
            import numpy as np
        except Exception as exc:  # noqa: BLE001 - NumPy can fail in its native loader
            raise _provider_failure(
                f"cannot import the embedding numeric runtime (numpy): {type(exc).__name__}"
            ) from None

        tokens, instruction_length = self.prepare(text, query=query)
        try:
            import torch

            # Tensor construction is inside the guard too: a bad token payload
            # or an exhausted device raises here, and leaking a raw torch error
            # past the adapter would leave the failure unattributed (§32).
            batch = {
                key: torch.tensor([tokens[key]], dtype=torch.long, device=self._device)
                for key in ("input_ids", "attention_mask")
            }
            with torch.inference_mode():
                output = self._model(**batch, use_cache=False)
                pooled = self._pool(
                    output.last_hidden_state, batch["attention_mask"], instruction_length
                )
                vector = pooled.float().cpu().numpy()
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - inference faults are provider failures
            raise _provider_failure(f"embedding inference failed: {type(exc).__name__}") from None
        try:
            # The model's output is still provider data until it is checked and
            # converted, so a fault here (a foreign array type, a failing
            # `astype`) is attributed like one rather than escaping raw.
            self._check(vector)
            # The norm is taken in float64 so that finite float32 values cannot
            # overflow while being squared.
            wide = vector.astype(np.float64)
            vector = (wide / np.linalg.norm(wide)).astype(np.float32)
            self._check(vector, normalized=True)
        except SystemFailure:
            raise
        except Exception as exc:  # noqa: BLE001 - output conversion faults are provider failures
            raise _provider_failure(
                f"embedding post-processing failed: {type(exc).__name__}"
            ) from None
        return vector

    def _check(self, vector, *, normalized: bool = False) -> None:
        import numpy as np

        value = np.asarray(vector)
        if value.shape != (self._candidate.dimension,) or value.dtype.kind != "f":
            raise _provider_failure(
                f"expected a floating vector ({self._candidate.dimension},), got {value.shape}"
            )
        if not np.isfinite(value).all():
            raise _provider_failure("non-finite embedding")
        norm = float(np.linalg.norm(value.astype(np.float64)))
        if not np.isfinite(norm) or norm == 0:
            raise _provider_failure("zero or non-finite embedding norm")
        # A float32 arithmetic tolerance, not a quality threshold.
        if normalized and not np.isclose(norm, 1.0, rtol=1e-5, atol=1e-6):
            raise _provider_failure("embedding is not L2 normalized")

    # ----------------------------------------------------------------- port

    def embed_documents(self, texts: Sequence[str]) -> Sequence[Vector]:
        return [self._embed(text, query=False) for text in texts]

    def embed_query(self, text: str) -> Vector:
        return self._embed(text, query=True)
