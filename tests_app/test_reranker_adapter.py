"""BGE reranker adapter contract — M4-6, `RerankerPort` (§22.1).

The real model is 568M parameters, so the adapter *contract* is exercised with an
injected fake tokenizer and model: pinning, pair formation, one batch per call,
the sequence budget, cardinality, finiteness, Python floats and the failure
mapping are all observable without loading weights. The real-model contract
smoke is `test_reranker_smoke.py`.

Requires the `embedding` extra (torch); skipped without it.
"""

from __future__ import annotations

import re
import threading
import time
from types import SimpleNamespace

import pytest

from dask.ai.ports.rerank import RerankerPort
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.reranking import transformers_bge
from dask.infrastructure.reranking.transformers_bge import (
    DEVICE,
    DTYPE,
    MAX_LENGTH,
    MODEL_ID,
    MODEL_REVISION,
    TransformersBgeReranker,
)

torch = pytest.importorskip("torch", reason="the embedding extra is not installed")


class FakeTokenizer:
    """One token per character; a pair is `<s> q </s></s> p </s>` (4 specials).

    Records every call, so a test can see which encoding ran: the query alone,
    the pair preflight (plain lists) or the padded tensor batch.
    """

    is_fast = True

    def __init__(self, error: Exception | None = None, *, tensor_extra: int = 0) -> None:
        self.error = error
        self.tensor_extra = tensor_extra  # widen the tensor batch to fake an inconsistency
        self.calls: list[tuple[object, dict]] = []

    def num_special_tokens_to_add(self, pair: bool = False) -> int:
        return 4 if pair else 2

    @staticmethod
    def pair_ids(query: str, passage: str) -> list[int]:
        return [0] + [5] * len(query) + [2, 2] + [6] * len(passage) + [2]

    def __call__(self, text, **kwargs):
        self.calls.append((text, kwargs))
        if self.error is not None:
            raise self.error
        if isinstance(text, str):
            ids = [5] * len(text)
            if kwargs.get("add_special_tokens", True):
                ids = [0, *ids, 2]
            return {"input_ids": ids, "attention_mask": [1] * len(ids)}
        rows = [self.pair_ids(query, passage) for query, passage in text]
        if kwargs.get("return_tensors") != "pt":
            return {"input_ids": rows, "attention_mask": [[1] * len(row) for row in rows]}
        width = max(map(len, rows)) + self.tensor_extra
        ids = torch.ones((len(rows), width), dtype=torch.long)
        mask = torch.zeros((len(rows), width), dtype=torch.long)
        for index, row in enumerate(rows):
            ids[index, : len(row)] = torch.tensor(row)
            mask[index, : len(row)] = 1
        return {"input_ids": ids, "attention_mask": mask}

    def kinds(self) -> list[str]:
        """`query`, `preflight` or `tensors`, per call, in order."""
        return [
            "query" if isinstance(text, str)
            else "tensors" if kwargs.get("return_tensors") == "pt"
            else "preflight"
            for text, kwargs in self.calls
        ]


class XLMRobertaForSequenceClassification:
    """Fake model named like the pinned architecture; logits are scripted."""

    def __init__(self, logits=None, *, error: Exception | None = None, delay: float = 0.0):
        self.logits = logits
        self.error = error
        self.delay = delay
        self.training = True
        self.calls: list[dict] = []
        self.active = 0
        self.max_active = 0
        self.moved_to: list[str] = []
        self.config = SimpleNamespace(num_labels=1)
        self.dtype = torch.float16

    def eval(self):
        self.training = False
        return self

    def train(self, mode: bool = True):  # pragma: no cover - must never be called
        raise AssertionError("score() must not switch the model to training mode")

    def to(self, device):
        self.moved_to.append(device)
        return self

    def parameters(self):
        return iter([torch.zeros(1, dtype=self.dtype)])

    def __call__(self, *, input_ids, attention_mask, return_dict):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            self.calls.append(
                {
                    "rows": input_ids.shape[0],
                    "inference_mode": torch.is_inference_mode_enabled(),
                    "training": self.training,
                    "return_dict": return_dict,
                }
            )
            if self.delay:
                time.sleep(self.delay)
            if self.error is not None:
                raise self.error
            logits = self.logits
            if logits is None:
                logits = torch.arange(input_ids.shape[0], dtype=torch.float16).reshape(-1, 1)
            return SimpleNamespace(logits=logits)
        finally:
            self.active -= 1


def reranker(logits=None, *, tokenizer: FakeTokenizer | None = None, **model_kwargs):
    tokenizer = tokenizer or FakeTokenizer()
    model = XLMRobertaForSequenceClassification(logits, **model_kwargs)
    return TransformersBgeReranker(tokenizer, model, device="cpu"), tokenizer, model


# ---------------------------------------------------------------- pinning


def test_the_model_and_revision_are_pinned_to_the_m4_5_selection() -> None:
    assert MODEL_ID == "BAAI/bge-reranker-v2-m3"
    assert MODEL_REVISION == "953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e"
    assert re.fullmatch(r"[0-9a-f]{40}", MODEL_REVISION)  # a full SHA, never a branch
    assert (DEVICE, DTYPE, MAX_LENGTH) == ("cuda", "float16", 2048)


def test_the_adapter_satisfies_the_port() -> None:
    adapter, *_ = reranker()
    assert isinstance(adapter, RerankerPort)


# ---------------------------------------------------------------- load


class LoadSpy:
    """Replaces the Hub client and the two Transformers factories."""

    def __init__(self, monkeypatch, tmp_path, *, cuda: bool = True, snapshot_name=MODEL_REVISION,
                 model=None, tokenizer=None, snapshot_error: Exception | None = None) -> None:
        import huggingface_hub
        import transformers

        self.snapshot = tmp_path / snapshot_name
        self.snapshot_calls: list[tuple[tuple, dict]] = []
        self.tokenizer_calls: list[tuple[tuple, dict]] = []
        self.model_calls: list[tuple[tuple, dict]] = []
        self.model = model or XLMRobertaForSequenceClassification()
        self.tokenizer = tokenizer or FakeTokenizer()
        spy = self

        def snapshot_download(*args, **kwargs):
            spy.snapshot_calls.append((args, kwargs))
            if snapshot_error is not None:
                raise snapshot_error
            return str(spy.snapshot)

        class Tokenizer:
            @staticmethod
            def from_pretrained(*args, **kwargs):
                spy.tokenizer_calls.append((args, kwargs))
                return spy.tokenizer

        class Model:
            @staticmethod
            def from_pretrained(*args, **kwargs):
                spy.model_calls.append((args, kwargs))
                return spy.model

        monkeypatch.setattr(torch.cuda, "is_available", lambda: cuda)
        monkeypatch.setattr(huggingface_hub, "snapshot_download", snapshot_download)
        monkeypatch.setattr(transformers, "AutoTokenizer", Tokenizer)
        monkeypatch.setattr(transformers, "AutoModelForSequenceClassification", Model)


def test_load_resolves_the_pinned_revision_without_remote_code_in_fp16_on_cuda(
    monkeypatch, tmp_path
) -> None:
    spy = LoadSpy(monkeypatch, tmp_path)
    adapter = TransformersBgeReranker.load(cache_dir="/models", local_files_only=True)
    assert spy.snapshot_calls == [
        ((MODEL_ID,), {"revision": MODEL_REVISION, "cache_dir": "/models", "local_files_only": True})
    ]
    (tokenizer_args, tokenizer_kwargs), = spy.tokenizer_calls
    (model_args, model_kwargs), = spy.model_calls
    # Loaded by the snapshot path, so the files are the pinned revision's.
    assert tokenizer_args == model_args == (str(spy.snapshot),)
    assert tokenizer_kwargs == {"local_files_only": True, "trust_remote_code": False}
    assert model_kwargs == {
        "local_files_only": True,
        "trust_remote_code": False,
        "dtype": torch.float16,
    }
    assert spy.model.moved_to == ["cuda"]
    assert spy.model.training is False
    assert adapter.device == "cuda"


def test_load_refuses_without_cuda_instead_of_falling_back_to_cpu(monkeypatch, tmp_path) -> None:
    spy = LoadSpy(monkeypatch, tmp_path, cuda=False)
    with pytest.raises(SystemFailure) as caught:
        TransformersBgeReranker.load()
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert "CUDA" in str(caught.value)
    assert spy.snapshot_calls == [] and spy.model_calls == []


def test_a_revision_missing_from_the_cache_fails_without_leaking_the_hub_message(
    monkeypatch, tmp_path
) -> None:
    LoadSpy(monkeypatch, tmp_path, snapshot_error=OSError("/secret/path not in cache"))
    with pytest.raises(SystemFailure) as caught:
        TransformersBgeReranker.load(local_files_only=True)
    assert "OSError" in str(caught.value) and "/secret/path" not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_a_snapshot_of_another_revision_is_refused(monkeypatch, tmp_path) -> None:
    spy = LoadSpy(monkeypatch, tmp_path, snapshot_name="main")
    with pytest.raises(SystemFailure, match="pinned revision"):
        TransformersBgeReranker.load()
    assert spy.model_calls == []


@pytest.mark.parametrize("defect", ["dtype", "labels", "architecture", "slow_tokenizer"])
def test_a_loaded_model_that_is_not_the_pinned_one_is_refused(
    monkeypatch, tmp_path, defect: str
) -> None:
    model = XLMRobertaForSequenceClassification()
    tokenizer = FakeTokenizer()
    if defect == "dtype":
        model.dtype = torch.float32
    elif defect == "labels":
        model.config.num_labels = 2
    elif defect == "architecture":
        model = type("BertForSequenceClassification", (XLMRobertaForSequenceClassification,), {})()
    else:
        tokenizer.is_fast = False
    LoadSpy(monkeypatch, tmp_path, model=model, tokenizer=tokenizer)
    with pytest.raises(SystemFailure, match="not the pinned"):
        TransformersBgeReranker.load()


# ---------------------------------------------------------------- scoring


def test_one_batch_of_query_passage_pairs_in_input_order() -> None:
    adapter, tokenizer, model = reranker()
    adapter.score("개학일은?", ["가", "나", "다"])
    assert tokenizer.kinds() == ["query", "preflight", "tensors"]
    (query, query_kwargs), (checked, preflight_kwargs), (pairs, kwargs) = tokenizer.calls
    assert query == "개학일은?" and query_kwargs == {"add_special_tokens": False}
    assert checked == pairs == [["개학일은?", "가"], ["개학일은?", "나"], ["개학일은?", "다"]]
    # The preflight builds no tensors and neither call pads to a cut or truncates.
    assert preflight_kwargs == {"padding": False, "truncation": False}
    assert kwargs == {"padding": True, "truncation": False, "return_tensors": "pt"}
    assert [call["rows"] for call in model.calls] == [3]


def test_the_passages_are_scored_as_given_with_nothing_added() -> None:
    # M4-7 compares the query + representative-passage contract; no title,
    # document id, date or instruction may be prepended here.
    adapter, tokenizer, _ = reranker()
    adapter.score("q", ["passage text"])
    pair = [["q", "passage text"]]
    assert [text for text, _ in tokenizer.calls] == ["q", pair, pair]


def test_scores_are_aligned_python_floats_one_per_passage() -> None:
    logits = torch.tensor([[0.1], [0.9], [0.5]], dtype=torch.float16)
    adapter, *_ = reranker(logits)
    scores = adapter.score("q", ["a", "b", "c"])
    assert isinstance(scores, tuple) and len(scores) == 3
    assert all(type(value) is float for value in scores)
    assert scores == pytest.approx([0.1, 0.9, 0.5], abs=1e-3)
    # The adapter does not reorder: the highest score stays in second place.
    assert max(range(3), key=scores.__getitem__) == 1


def test_no_passages_means_no_scores_and_no_model_call() -> None:
    adapter, tokenizer, model = reranker()
    assert adapter.score("q", []) == ()
    assert tokenizer.calls == [] and model.calls == []


@pytest.mark.parametrize(
    "query,passages",
    [("", ["a"]), ("   ", ["a"]), ("q", ["a", ""]), ("q", ["a", " \n"]), ("q", ["a", None])],
)
def test_an_empty_query_or_passage_is_refused_before_inference(query, passages) -> None:
    adapter, tokenizer, model = reranker()
    with pytest.raises(SystemFailure) as caught:
        adapter.score(query, passages)
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert tokenizer.calls == [] and model.calls == []


def passage_of(pair_length: int, query: str = "q") -> str:
    """A passage whose pair with `query` is exactly `pair_length` tokens."""
    return "p" * (pair_length - len(query) - 4)


def test_a_pair_at_the_budget_is_scored() -> None:
    adapter, tokenizer, model = reranker()
    assert len(adapter.score("q", ["a", passage_of(MAX_LENGTH)])) == 2
    assert tokenizer.kinds() == ["query", "preflight", "tensors"]
    assert len(model.calls) == 1


def test_an_oversized_pair_fails_before_any_tensor_is_built() -> None:
    # One pair one token over the budget, among pairs that fit.
    adapter, tokenizer, model = reranker()
    with pytest.raises(SystemFailure, match="token overflow: 2049 > 2048") as caught:
        adapter.score("q", ["a", passage_of(MAX_LENGTH + 1), "b"])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert tokenizer.kinds() == ["query", "preflight"]  # no padded tensor batch
    assert model.calls == []


def test_a_query_that_cannot_fit_beside_any_passage_is_not_encoded_per_passage() -> None:
    # query + the pair's 4 special tokens = 2049: refused from the query alone,
    # so the long query is never copied into one pair per candidate.
    query = "q" * (MAX_LENGTH - 3)
    adapter, tokenizer, model = reranker()
    with pytest.raises(SystemFailure, match="the query alone needs 2049 > 2048"):
        adapter.score(query, ["a"] * 20)
    assert tokenizer.kinds() == ["query"]
    assert model.calls == []


def test_a_tensor_batch_wider_than_the_preflight_is_refused() -> None:
    adapter, _, model = reranker(tokenizer=FakeTokenizer(tensor_extra=1))
    with pytest.raises(SystemFailure, match="padded to"):
        adapter.score("q", ["a"])
    assert model.calls == []


def test_the_input_texts_are_not_changed() -> None:
    adapter, tokenizer, _ = reranker()
    passages = ["  가 ", "나\n"]
    adapter.score(" 질문 ", passages)
    assert passages == ["  가 ", "나\n"]
    assert tokenizer.calls[-1][0] == [[" 질문 ", "  가 "], [" 질문 ", "나\n"]]


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_score_is_refused(value: float) -> None:
    adapter, *_ = reranker(torch.tensor([[0.2], [value], [0.1]]))
    with pytest.raises(SystemFailure, match="non-finite") as caught:
        adapter.score("q", ["a", "b", "c"])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER


@pytest.mark.parametrize(
    "logits",
    [
        torch.tensor([[0.2], [0.1]]),  # one score short
        torch.tensor([[0.2], [0.1], [0.3], [0.4]]),  # one score too many
        torch.tensor([0.2, 0.1, 0.3]),  # flat — not the single-logit head's shape
        torch.tensor([[0.2, 0.0], [0.1, 0.0], [0.3, 0.0]]),  # two labels
        torch.tensor(0.5),  # one scalar for three passages
    ],
)
def test_output_that_does_not_give_one_score_per_passage_is_refused(logits) -> None:
    adapter, *_ = reranker(logits)
    with pytest.raises(SystemFailure, match="shape"):
        adapter.score("q", ["a", "b", "c"])


def test_inference_runs_in_eval_and_inference_mode_and_never_trains() -> None:
    adapter, _, model = reranker()
    adapter.score("q", ["a"])
    adapter.score("q", ["a", "b"])
    assert all(call["inference_mode"] and not call["training"] for call in model.calls)
    assert all(call["return_dict"] is True for call in model.calls)


@pytest.mark.parametrize(
    "where,error",
    [
        ("tokenizer", ValueError("secret query text")),
        ("model", RuntimeError("CUDA out of memory. secret query text")),
    ],
)
def test_runtime_faults_are_provider_failures_without_the_library_message(where, error) -> None:
    tokenizer = FakeTokenizer(error=error if where == "tokenizer" else None)
    model = XLMRobertaForSequenceClassification(error=error if where == "model" else None)
    adapter = TransformersBgeReranker(tokenizer, model, device="cpu")
    with pytest.raises(SystemFailure) as caught:
        adapter.score("secret query text", ["a"])
    assert caught.value.component is FailedComponent.EXTERNAL_PROVIDER
    assert type(error).__name__ in str(caught.value)
    assert "secret" not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_a_model_that_cannot_be_put_in_eval_mode_is_a_provider_failure() -> None:
    class Broken(XLMRobertaForSequenceClassification):
        def eval(self):
            raise RuntimeError("boom")

    with pytest.raises(SystemFailure, match="RuntimeError"):
        TransformersBgeReranker(FakeTokenizer(), Broken(), device="cpu")


def test_concurrent_calls_do_not_overlap_on_the_shared_tokenizer_and_model() -> None:
    adapter, _, model = reranker(delay=0.02)
    threads = [threading.Thread(target=adapter.score, args=("q", ["a", "b"])) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(model.calls) == 4 and model.max_active == 1


def test_the_adapter_module_imports_no_ml_runtime_at_import_time() -> None:
    # Importing the module must cost nothing (wiring imports it lazily anyway).
    source = transformers_bge.__file__
    with open(source, encoding="utf-8") as handle:
        header = handle.read().split("class TransformersBgeReranker", 1)[0]
    assert "import torch" not in header and "import transformers" not in header
