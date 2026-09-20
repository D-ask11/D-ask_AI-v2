"""Embedding adapter encoding contract — §16 Representation Invariant.

The real model is a multi-gigabyte download, so the encoding *contract* is
exercised with an injected fake tokenizer and model: prefixes, stripping,
instruction masking, the sequence budget and the normalization are all
observable without loading weights. The frozen configuration values themselves
are checked in `test_embedding_config.py`, and a real-model run is in
`test_pilot_smoke.py`.

Requires the `embedding` extra; skipped without it.
"""

from __future__ import annotations

from dataclasses import replace

import numpy as np
import pytest

from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.embedding.frozen_candidate import KANANA_NANO_2_1B
from dask.infrastructure.embedding.transformers_adapter import TransformersEmbeddingAdapter

torch = pytest.importorskip("torch", reason="the embedding extra is not installed")

DIMENSION = 4


class FakeTokenizer:
    """Deterministic whitespace tokenizer with a leading special token."""

    is_fast = True
    padding_side = "right"

    def __call__(self, text, **kwargs):
        ids = self.encode(text, **kwargs)
        return {"input_ids": ids, "attention_mask": [1] * len(ids)}

    def encode(self, text, **kwargs):
        # id 1 stands in for a BOS/CLS special token.
        return [1] + [2 + (len(word) % 5) for word in text.split()]


class FakeModel:
    """Returns one distinct hidden row per token position."""

    def __init__(self) -> None:
        self.seen: list[dict] = []
        self.tokenizer = FakeTokenizer()

    def eval(self):
        return self

    def __call__(self, *, input_ids, attention_mask, use_cache=False):
        self.seen.append({"input_ids": input_ids.tolist()[0]})
        length = input_ids.shape[1]
        rows = torch.arange(1, length * DIMENSION + 1, dtype=torch.float32)
        hidden = rows.reshape(1, length, DIMENSION)
        return type("Output", (), {"last_hidden_state": hidden})()


def adapter(candidate=KANANA_NANO_2_1B, dimension: int = DIMENSION):
    """The real frozen candidate, narrowed to a testable hidden size."""
    model = FakeModel()
    frozen = replace(candidate, dimension=dimension)
    return TransformersEmbeddingAdapter(frozen, model.tokenizer, model), model


def test_the_padding_side_is_applied_to_the_tokenizer() -> None:
    encoder, model = adapter()
    assert model.tokenizer.padding_side == KANANA_NANO_2_1B.padding_side


def test_the_query_path_prepends_the_instruction_and_the_document_path_does_not() -> None:
    encoder, model = adapter()
    encoder.embed_query("언제 개학하나요")
    encoder.embed_documents(["언제 개학하나요"])
    query_tokens, document_tokens = model.seen[0]["input_ids"], model.seen[1]["input_ids"]
    assert len(query_tokens) > len(document_tokens)
    assert document_tokens == FakeTokenizer().encode("언제 개학하나요")


def test_strip_input_removes_surrounding_whitespace_before_the_prefix() -> None:
    encoder, model = adapter()
    encoder.embed_documents(["  hello world  "])
    assert model.seen[0]["input_ids"] == FakeTokenizer().encode("hello world")


def test_instruction_masking_excludes_the_prefix_tokens() -> None:
    encoder, _ = adapter()
    prefix_length = len(FakeTokenizer().encode(KANANA_NANO_2_1B.query_prefix.strip()))
    tokens, instruction_length = encoder.prepare("질문", query=True)
    assert instruction_length == prefix_length
    # The document path masks nothing.
    assert encoder.prepare("질문", query=False)[1] == 0


def test_vectors_are_l2_normalized_and_finite() -> None:
    encoder, _ = adapter()
    vector = encoder.embed_query("질문")
    assert vector.shape == (DIMENSION,)
    assert np.isfinite(vector).all()
    assert float(np.linalg.norm(vector.astype(np.float64))) == pytest.approx(1.0, rel=1e-6)


def test_embed_documents_preserves_input_order_and_count() -> None:
    encoder, _ = adapter()
    vectors = encoder.embed_documents(["alpha", "beta gamma", "delta"])
    assert len(vectors) == 3
    # Distinct inputs give distinct vectors, so order is observable.
    assert not np.allclose(vectors[0], vectors[1])
    repeated = encoder.embed_documents(["alpha"])
    assert np.allclose(vectors[0], repeated[0])


def test_an_over_long_input_is_refused_rather_than_truncated() -> None:
    encoder, _ = adapter()
    long_text = " ".join(["word"] * (KANANA_NANO_2_1B.max_length + 10))
    with pytest.raises(SystemFailure, match="token overflow") as caught:
        encoder.embed_documents([long_text])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_empty_text_is_refused() -> None:
    encoder, _ = adapter()
    with pytest.raises(SystemFailure, match="empty text"):
        encoder.embed_documents(["   "])


def test_an_unexpected_hidden_dimension_is_a_provider_failure() -> None:
    # The adapter is bound to a declared dimension; a model that disagrees is a
    # failure, not a silently reshaped vector.
    encoder, _ = adapter(dimension=DIMENSION + 1)
    with pytest.raises(SystemFailure, match="unexpected token embedding shape"):
        encoder.embed_query("질문")


def test_an_unknown_device_is_rejected_without_fallback() -> None:
    with pytest.raises(ValueError, match="no automatic fallback"):
        TransformersEmbeddingAdapter.load(KANANA_NANO_2_1B, device="mps")


class ExplodingTokenizer(FakeTokenizer):
    """A tokenizer that fails the way a real one can: from inside its own code."""

    def __init__(self, *, on_encode: bool = False) -> None:
        self.on_encode = on_encode

    def __call__(self, text, **kwargs):
        if not self.on_encode:
            raise RuntimeError("tokenizer internal fault")
        # Bypass the override so only the adapter's separate instruction
        # `encode` call fails; the main tokenization must still succeed for
        # the instruction path to be reached at all.
        ids = FakeTokenizer.encode(self, text, **kwargs)
        return {"input_ids": ids, "attention_mask": [1] * len(ids)}

    def encode(self, text, **kwargs):
        if self.on_encode:
            raise RuntimeError("instruction encode fault")
        return super().encode(text, **kwargs)


def exploding_adapter(*, on_encode: bool = False):
    model = FakeModel()
    tokenizer = ExplodingTokenizer(on_encode=on_encode)
    return TransformersEmbeddingAdapter(
        replace(KANANA_NANO_2_1B, dimension=DIMENSION), tokenizer, model
    )


def test_a_tokenizer_fault_is_a_provider_system_failure_not_a_raw_error() -> None:
    # §32 failure attribution: a raw RuntimeError escaping the adapter leaves
    # the boundary unable to say which component failed.
    encoder = exploding_adapter()
    with pytest.raises(SystemFailure, match="tokenization failed") as caught:
        encoder.embed_documents(["질문"])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    with pytest.raises(SystemFailure, match="tokenization failed"):
        encoder.embed_query("질문")


def test_an_instruction_encode_fault_is_also_attributed() -> None:
    encoder = exploding_adapter(on_encode=True)
    with pytest.raises(SystemFailure, match="instruction tokenization failed") as caught:
        encoder.embed_query("질문")
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_model_inference_fault_is_attributed() -> None:
    class ExplodingModel(FakeModel):
        def __call__(self, **kwargs):
            raise RuntimeError("CUDA error: out of memory")

    model = ExplodingModel()
    encoder = TransformersEmbeddingAdapter(
        replace(KANANA_NANO_2_1B, dimension=DIMENSION), model.tokenizer, model
    )
    with pytest.raises(SystemFailure, match="embedding inference failed") as caught:
        encoder.embed_query("질문")
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_malformed_token_payload_is_attributed_not_leaked() -> None:
    class BadPayloadTokenizer(FakeTokenizer):
        def __call__(self, text, **kwargs):
            # Length passes the emptiness checks but the ids are not integers,
            # so tensor construction is what fails.
            return {"input_ids": [object()], "attention_mask": [1]}

    model = FakeModel()
    encoder = TransformersEmbeddingAdapter(
        replace(KANANA_NANO_2_1B, dimension=DIMENSION), BadPayloadTokenizer(), model
    )
    with pytest.raises(SystemFailure) as caught:
        encoder.embed_documents(["질문"])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_malformed_tokenizer_payload_is_attributed_not_leaked() -> None:
    """A tokenizer that omits a key must not leak a bare KeyError (§32)."""

    class NoAttentionMask(FakeTokenizer):
        def __call__(self, text, **kwargs):
            return {"input_ids": FakeTokenizer.encode(self, text)}

    class NotASequence(FakeTokenizer):
        def __call__(self, text, **kwargs):
            return {"input_ids": 5, "attention_mask": 5}

    for tokenizer in (NoAttentionMask(), NotASequence()):
        model = FakeModel()
        encoder = TransformersEmbeddingAdapter(
            replace(KANANA_NANO_2_1B, dimension=DIMENSION), tokenizer, model
        )
        with pytest.raises(SystemFailure, match="malformed tokenizer output") as caught:
            encoder.embed_documents(["질문"])
        assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_model_that_fails_to_prepare_is_attributed() -> None:
    class UnpreparableModel:
        tokenizer = FakeTokenizer()

        def eval(self):
            raise RuntimeError("device lost during eval")

    with pytest.raises(SystemFailure, match="cannot prepare the embedding model") as caught:
        TransformersEmbeddingAdapter(
            replace(KANANA_NANO_2_1B, dimension=DIMENSION),
            FakeTokenizer(),
            UnpreparableModel(),
        )
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


def test_a_tokenizer_that_rejects_configuration_is_attributed() -> None:
    # A tokenizer whose padding_side cannot be set is a provider object
    # misbehaving, not a caller error.
    class FrozenTokenizer:
        __slots__ = ()
        is_fast = True

    with pytest.raises(SystemFailure, match="cannot prepare the embedding model") as caught:
        TransformersEmbeddingAdapter(
            replace(KANANA_NANO_2_1B, dimension=DIMENSION), FrozenTokenizer(), FakeModel()
        )
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
