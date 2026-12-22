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
        TransformersEmbeddingAdapter.load(KANANA_NANO_2_1B, device="tpu")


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


# ------------------------------------- library message must not be loggable

# The rule `test_openai_adapter.py` pins for the generation provider, applied to
# every raise site here: `dask.api.errors` logs a `SystemFailure` with
# `exc_info`, so a copied `str(exc)` or a chained `__cause__` would carry the
# library's own wording — which can echo input text, a path or a Hub response —
# into the log. Only the exception type may survive.

SENTINEL = "SENSITIVE_EMBEDDING_PROVIDER_MARKER"
NUMPY_SENTINEL = "SENSITIVE_NUMPY_IMPORT_MARKER"
CUDA_SENTINEL = "SENSITIVE_CUDA_PROBE_MARKER"
MPS_SENTINEL = "SENSITIVE_MPS_PROBE_MARKER"


class _SentinelTokenizer(FakeTokenizer):
    def __init__(self, *, on: str) -> None:
        self.on = on

    def __call__(self, text, **kwargs):
        if self.on == "tokenize":
            raise RuntimeError(f"tokenizer fault {SENTINEL}")
        # Base `encode`, so that in "instruction" mode only the adapter's
        # separate instruction `encode` call fails.
        ids = FakeTokenizer.encode(self, text, **kwargs)
        if self.on == "payload":
            return {"input_ids": ids}  # no attention_mask
        return {"input_ids": ids, "attention_mask": [1] * len(ids)}

    def encode(self, text, **kwargs):
        if self.on == "instruction":
            raise RuntimeError(f"instruction fault {SENTINEL}")
        return super().encode(text, **kwargs)


class _SentinelModel(FakeModel):
    def __init__(self, *, on: str = "") -> None:
        super().__init__()
        self.on = on

    def eval(self):
        if self.on == "eval":
            raise RuntimeError(f"eval fault {SENTINEL}")
        return self

    def __call__(self, **kwargs):
        if self.on == "inference":
            raise RuntimeError(f"CUDA error {SENTINEL}")
        return super().__call__(**kwargs)


def _failure_from(path: str) -> SystemFailure:
    frozen = replace(KANANA_NANO_2_1B, dimension=DIMENSION)
    with pytest.raises(SystemFailure) as caught:
        if path == "prepare":
            TransformersEmbeddingAdapter(frozen, FakeTokenizer(), _SentinelModel(on="eval"))
        elif path == "inference":
            model = _SentinelModel(on="inference")
            TransformersEmbeddingAdapter(frozen, model.tokenizer, model).embed_query("질문")
        else:
            encoder = TransformersEmbeddingAdapter(
                frozen, _SentinelTokenizer(on=path), FakeModel()
            )
            encoder.embed_query("질문")
    return caught.value


_LOAD_PATHS = ("snapshot", "load")


def _load_failure(monkeypatch, path: str) -> SystemFailure:
    import builtins

    import huggingface_hub
    import transformers

    if path == "import":
        # A native library that cannot be loaded surfaces as OSError, not
        # ImportError (re-review reproduction).
        real_import = builtins.__import__

        def failing_import(name, *args, **kwargs):
            if name == "torch":
                raise OSError(f"libtorch_cuda.so: {SENTINEL}")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", failing_import)
        with pytest.raises(SystemFailure) as caught:
            TransformersEmbeddingAdapter.load(KANANA_NANO_2_1B, device="cpu")
        return caught.value

    def fail_snapshot(*args, **kwargs):
        raise RuntimeError(f"hub said {SENTINEL}")

    def snapshot_ok(*args, **kwargs):
        return f"/nonexistent/{KANANA_NANO_2_1B.revision}"

    def fail_load(*args, **kwargs):
        raise OSError(f"cannot read {SENTINEL}/config.json")

    if path == "snapshot":
        monkeypatch.setattr(huggingface_hub, "snapshot_download", fail_snapshot)
    else:
        monkeypatch.setattr(huggingface_hub, "snapshot_download", snapshot_ok)
        monkeypatch.setattr(transformers.AutoModel, "from_pretrained", fail_load)
    with pytest.raises(SystemFailure) as caught:
        TransformersEmbeddingAdapter.load(KANANA_NANO_2_1B, device="cpu")
    return caught.value


def _assert_not_leaked(
    failure: SystemFailure, type_name: str, sentinel: str = SENTINEL
) -> None:
    import logging
    import traceback

    from dask.log import JsonFormatter

    assert failure.component is FailedComponent.EXTERNAL_PROVIDER
    assert sentinel not in str(failure)
    assert type_name in str(failure)  # the safe attribution survives
    assert failure.__cause__ is None
    assert failure.__suppress_context__ is True
    rendered = "".join(traceback.format_exception(type(failure), failure, failure.__traceback__))
    assert sentinel not in rendered
    record = logging.LogRecord(
        "dask.api.error", logging.ERROR, __file__, 1, "system failure", None,
        (type(failure), failure, failure.__traceback__),
    )
    text = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    for formatter in (text, JsonFormatter()):
        assert sentinel not in formatter.format(record)


def _assert_installed_handlers_do_not_leak(
    failure: SystemFailure, sentinel: str, capsys
) -> None:
    import logging

    from dask.log import configure_logging

    try:
        for fmt in ("text", "json"):
            configure_logging(level="ERROR", fmt=fmt)
            logging.getLogger("dask.api.error").error(
                "system failure", exc_info=failure, extra={"outcome": "SYSTEM_FAILURE"}
            )
    finally:
        configure_logging(level="WARNING", fmt="json")
    captured = capsys.readouterr()
    assert str(failure) in captured.err  # both configured handlers emitted the safe failure
    assert sentinel not in captured.err + captured.out


@pytest.mark.parametrize(
    "path,type_name",
    [
        ("prepare", "RuntimeError"),
        ("tokenize", "RuntimeError"),
        ("payload", "KeyError"),
        ("instruction", "RuntimeError"),
        ("inference", "RuntimeError"),
    ],
)
def test_no_encoding_failure_carries_the_library_message(path: str, type_name: str) -> None:
    _assert_not_leaked(_failure_from(path), type_name)


@pytest.mark.parametrize(
    "path,type_name",
    [("import", "OSError"), ("snapshot", "RuntimeError"), ("load", "OSError")],
)
def test_no_load_failure_carries_the_library_message(monkeypatch, path, type_name) -> None:
    pytest.importorskip("transformers")
    _assert_not_leaked(_load_failure(monkeypatch, path), type_name)


def test_no_post_processing_failure_carries_the_library_message(monkeypatch) -> None:
    # Re-review reproduction: the model's output is converted after inference;
    # a conversion fault there must be attributed and sanitized like one inside.
    class FailingConversion(np.ndarray):
        def astype(self, *args, **kwargs):
            raise RuntimeError(f"cannot convert {SENTINEL}")

    to_numpy = torch.Tensor.numpy
    monkeypatch.setattr(
        torch.Tensor, "numpy", lambda self, *a, **k: to_numpy(self, *a, **k).view(FailingConversion)
    )
    encoder, _ = adapter()
    with pytest.raises(SystemFailure, match="embedding post-processing failed") as caught:
        encoder.embed_query("질문")
    _assert_not_leaked(caught.value, "RuntimeError")


def test_no_numpy_import_failure_carries_the_native_message(
    monkeypatch, capsys
) -> None:
    import builtins

    real_import = builtins.__import__

    def failing_import(name, *args, **kwargs):
        if name == "numpy":
            raise OSError(NUMPY_SENTINEL)
        return real_import(name, *args, **kwargs)

    encoder, _ = adapter()
    with monkeypatch.context() as guarded:
        guarded.setattr(builtins, "__import__", failing_import)
        with pytest.raises(SystemFailure) as caught:
            encoder.embed_query("질문")
    _assert_not_leaked(caught.value, "OSError", NUMPY_SENTINEL)
    _assert_installed_handlers_do_not_leak(caught.value, NUMPY_SENTINEL, capsys)


def test_no_cuda_probe_failure_carries_the_native_message(monkeypatch, capsys) -> None:
    pytest.importorskip("transformers")

    with monkeypatch.context() as guarded:
        guarded.setattr(
            torch.cuda,
            "is_available",
            lambda: (_ for _ in ()).throw(RuntimeError(CUDA_SENTINEL)),
        )
        with pytest.raises(SystemFailure) as caught:
            TransformersEmbeddingAdapter.load(
                KANANA_NANO_2_1B, device="cuda", local_files_only=True
            )
    _assert_not_leaked(caught.value, "RuntimeError", CUDA_SENTINEL)
    _assert_installed_handlers_do_not_leak(caught.value, CUDA_SENTINEL, capsys)


def test_mps_is_an_accepted_device_and_an_unavailable_one_fails_without_fallback(monkeypatch) -> None:
    pytest.importorskip("transformers")

    with monkeypatch.context() as guarded:
        guarded.setattr(torch.backends.mps, "is_available", lambda: False)
        with pytest.raises(SystemFailure, match="MPS was requested but is unavailable"):
            TransformersEmbeddingAdapter.load(
                KANANA_NANO_2_1B, device="mps", local_files_only=True
            )


def test_an_mps_probe_failure_carries_the_native_message(monkeypatch, capsys) -> None:
    pytest.importorskip("transformers")

    with monkeypatch.context() as guarded:
        guarded.setattr(
            torch.backends.mps,
            "is_available",
            lambda: (_ for _ in ()).throw(RuntimeError(MPS_SENTINEL)),
        )
        with pytest.raises(SystemFailure) as caught:
            TransformersEmbeddingAdapter.load(
                KANANA_NANO_2_1B, device="mps", local_files_only=True
            )
    _assert_not_leaked(caught.value, "RuntimeError", MPS_SENTINEL)
    _assert_installed_handlers_do_not_leak(caught.value, MPS_SENTINEL, capsys)


def test_the_installed_handlers_do_not_emit_the_library_message(capsys) -> None:
    failure = _failure_from("inference")
    _assert_installed_handlers_do_not_leak(failure, SENTINEL, capsys)
