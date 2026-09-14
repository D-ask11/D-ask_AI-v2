"""Batch-one local embedding adapter; no parser, chunker or search store.

Uses pinned Transformers snapshots. No automatic download, dtype fallback,
chat template, manual EOS, or truncation. A tokenizer/model may be injected
for model-free unit tests.
"""
from pathlib import Path

from scripts.stage1_candidates import Candidate


class EmbeddingHealthError(ValueError):
    """An objective input/output contract failure, not a quality threshold."""


class RuntimeUnavailable(RuntimeError):
    """Incomplete runtime evidence; never classify as a candidate FAIL."""


def validate_vector(vector, dimension, *, normalized=False):
    import numpy as np

    value = np.asarray(vector)
    if value.shape != (dimension,) or value.dtype.kind != "f":
        raise EmbeddingHealthError(f"expected floating vector ({dimension},), got {value.shape}")
    if not np.isfinite(value).all():
        raise EmbeddingHealthError("non-finite embedding")
    norm = float(np.linalg.norm(value.astype(np.float64)))
    if not np.isfinite(norm) or norm == 0:
        raise EmbeddingHealthError("zero or non-finite embedding norm")
    # FP32 arithmetic tolerance, NOT a screening quality threshold.
    if normalized and not np.isclose(norm, 1.0, rtol=1e-5, atol=1e-6):
        raise EmbeddingHealthError("embedding is not L2 normalized")
    return value


def pool_hidden(hidden, attention_mask, candidate, instruction_length=0):
    import torch

    if (hidden.ndim != 3 or hidden.shape[0] != 1
            or hidden.shape[2] != candidate.dimension
            or attention_mask.shape != hidden.shape[:2]):
        raise EmbeddingHealthError("unexpected token embedding shape")
    positions = torch.nonzero(attention_mask[0], as_tuple=False).flatten()
    if positions.numel() == 0:
        raise EmbeddingHealthError("no unmasked tokens")
    if candidate.pooling == "cls":
        return hidden[0, positions[0]]
    if candidate.pooling == "last":
        return hidden[0, positions[-1]]
    # Exact Kanana helper semantics: exclude tokenizer.encode(instruction)
    # length from the beginning, then padding-mask mean. Batch size is one.
    mask = attention_mask.clone()
    mask[:, :instruction_length] = 0
    count = mask.sum()
    if count.item() == 0:
        raise EmbeddingHealthError("no tokens remain after instruction masking")
    return (hidden * mask.unsqueeze(-1).float()).sum(dim=1)[0] / count.float()


class EmbeddingAdapter:
    def __init__(self, candidate: Candidate, tokenizer, model, device="cpu"):
        candidate.validate()
        self.candidate = candidate
        self.tokenizer = tokenizer
        self.tokenizer.padding_side = candidate.padding_side
        self.model = model.eval()
        self.device = device

    @classmethod
    def from_cache(cls, candidate, *, device="cpu", cache_dir=None):
        """Only use an existing official Hub snapshot at the exact revision.

        Loading the local snapshot is essential for Kanana's nested tokenizer
        construction: config._name_or_path must never be a moving Hub model ID.
        """
        candidate.validate()
        try:
            import torch
            from huggingface_hub import snapshot_download
            from huggingface_hub.errors import LocalEntryNotFoundError
            from transformers import AutoModel, AutoTokenizer
        except ImportError as exc:
            raise RuntimeUnavailable("install requirements-stage1.lock first") from exc
        if device not in ("cpu", "cuda"):
            raise ValueError("device must be cpu or cuda; no automatic fallback")
        if device == "cuda" and not torch.cuda.is_available():
            raise RuntimeUnavailable("CUDA is unavailable")
        try:
            snapshot = Path(snapshot_download(candidate.model, revision=candidate.revision,
                                             cache_dir=cache_dir, local_files_only=True))
        except LocalEntryNotFoundError as exc:
            raise RuntimeUnavailable("pinned model snapshot is not cached") from exc
        if snapshot.name != candidate.revision:
            raise RuntimeUnavailable("snapshot path does not identify the frozen revision")
        model = AutoModel.from_pretrained(
            str(snapshot), local_files_only=True,
            trust_remote_code=candidate.trust_remote_code,
            dtype=torch.float32, attn_implementation=candidate.attention_backend,
        ).to(device)
        if candidate.trust_remote_code:
            # The official constructor also sets pad_token = eos_token.
            tokenizer = model.tokenizer
        else:
            tokenizer = AutoTokenizer.from_pretrained(
                str(snapshot), local_files_only=True, use_fast=candidate.use_fast,
                trust_remote_code=False,
            )
        if not tokenizer.is_fast:
            raise RuntimeUnavailable("frozen encoding requires the snapshot's fast tokenizer")
        return cls(candidate, tokenizer, model, device)

    def prepare(self, text, *, query):
        """No inference. Count the exact formatted input including special tokens."""
        if not isinstance(text, str) or not text.strip():
            raise EmbeddingHealthError("empty input")
        c = self.candidate
        content = text.strip() if c.strip_input else text
        prefix = c.query_prefix if query else c.document_prefix
        tokens = self.tokenizer(prefix + content, add_special_tokens=True,
                                truncation=False, padding=False,
                                return_attention_mask=True, return_token_type_ids=False)
        length = len(tokens["input_ids"])
        if length > c.max_length:
            raise EmbeddingHealthError(f"token overflow: {length} > {c.max_length}")
        if length == 0 or not any(tokens["attention_mask"]):
            raise EmbeddingHealthError("empty token sequence")
        instruction_length = 0
        if query and c.pooling == "mean_without_instruction":
            instruction_length = len(self.tokenizer.encode(prefix.strip(),
                                                          add_special_tokens=True,
                                                          truncation=False))
        return tokens, instruction_length

    def _embed(self, text, *, query):
        import numpy as np
        import torch

        tokens, instruction_length = self.prepare(text, query=query)
        batch = {key: torch.tensor([tokens[key]], dtype=torch.long, device=self.device)
                 for key in ("input_ids", "attention_mask")}
        with torch.inference_mode():
            output = self.model(**batch, use_cache=False)
            pooled = pool_hidden(output.last_hidden_state, batch["attention_mask"],
                                 self.candidate, instruction_length)
            vector = pooled.float().cpu().numpy()
        validate_vector(vector, self.candidate.dimension)
        # Float64 norm prevents finite FP32 values overflowing during squaring.
        vector = (vector.astype(np.float64) / np.linalg.norm(vector.astype(np.float64))).astype(np.float32)
        return validate_vector(vector, self.candidate.dimension, normalized=True)

    def embed_query(self, text):
        return self._embed(text, query=True)

    def embed_document(self, text):
        return self._embed(text, query=False)
