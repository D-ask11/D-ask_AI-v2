import contextlib
from dataclasses import FrozenInstanceError, replace
import io
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from scripts import stage1_sample as sample
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import (
    EmbeddingAdapter, EmbeddingHealthError, RuntimeUnavailable, pool_hidden, validate_vector,
)
from scripts.stage1_screening import (
    Passage, Query, construct_inputs, load_inputs, main, proxy, screen_in_memory,
)

try:
    import numpy as np
    import torch
except ImportError:
    np = torch = None


class CandidateInputTest(unittest.TestCase):
    def test_config_is_frozen_and_changes_rejected(self):
        identities = set()
        for c in CANDIDATES.values():
            c.validate()
            self.assertEqual(c.tokenizer_revision, c.revision)
            self.assertEqual(c.identity(), c.identity())
            identities.add(c.identity())
            with self.assertRaises(FrozenInstanceError):
                c.max_length = 1
            for changed in (replace(c, revision="main"), replace(c, dtype="float16"),
                            replace(c, truncation=True), replace(c, query_prefix="changed")):
                with self.assertRaises(ValueError):
                    changed.validate()
        self.assertEqual(len(identities), 3)
        with self.assertRaises(TypeError):
            CANDIDATES["new"] = next(iter(CANDIDATES.values()))

    def test_published_inputs_resolve_without_copying_ids_into_code(self):
        inputs = load_inputs()
        self.assertEqual(inputs, load_inputs())
        self.assertEqual(len(inputs.queries), 3)
        self.assertEqual(len(inputs.passages), 3)
        self.assertEqual(inputs.queries[0].negative_indices, (2,))
        self.assertEqual(inputs.queries[1].negative_indices, (2,))
        self.assertEqual(inputs.queries[2].negative_indices, (0, 1))
        with tempfile.TemporaryDirectory() as directory:
            changed = Path(directory) / "sample.json"
            changed.write_bytes(sample.ARTIFACT.read_bytes() + b"\n")
            with patch.object(sample, "ARTIFACT", changed):
                with self.assertRaisesRegex(ValueError, "artifact mismatch"):
                    load_inputs()

    def test_pool_preserves_alternatives_quote_bytes_and_unquoted_topics(self):
        def e(doc, quote=None):
            return {"document_id": doc, **({"quote": quote} if quote is not None else {})}
        items = [
            {"id": "a", "query": " question ", "evidence_groups": [
                {"items": [e("d1", " quote\n"), e("d2")]},
                {"items": [e("d1", " quote\n")]}]},
            {"id": "b", "query": "b", "evidence_groups": [{"items": [e("d2", "b")]}]},
            {"id": "c", "query": "c", "evidence_groups": [{"items": [e("d3", "c")]}]},
        ]
        docs = {f"d{i}": {"topic_slug": str(i)} for i in (1, 2, 3)}
        inputs = construct_inputs(["a", "b", "c"], items, docs, identities=("s", "g", "c"))
        self.assertEqual(inputs.queries[0].text, " question ")
        self.assertEqual(inputs.queries[0].positive_indices, (0, 1))
        self.assertEqual(inputs.queries[0].negative_indices, (3,))
        self.assertEqual(inputs.passages[1].group_index, 1)
        self.assertEqual(inputs.passages[0].quote, " quote\n")
        for ids in (["missing"], ["a", "a"], []):
            with self.assertRaises(ValueError):
                construct_inputs(ids, items, docs, identities=("s", "g", "c"))

    def test_execution_gate_never_loads_a_model(self):
        with patch.object(EmbeddingAdapter, "from_cache") as load, contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main([]), 2)
        load.assert_not_called()
        self.assertIn("--candidate", output.getvalue())


class FakeTokenizer:
    is_fast = True

    def __init__(self):
        self.seen = []
        self.forced_length = None

    def __call__(self, text, **kwargs):
        self.seen.append((text, kwargs))
        # Stand-in special tokens count in the overflow check too.
        n = self.forced_length or len(text) + 2
        return {"input_ids": list(range(n)), "attention_mask": [1] * n}

    def encode(self, text, **kwargs):
        return self(text, **kwargs)["input_ids"]


@unittest.skipIf(torch is None, "requires requirements-stage1.lock; no model download needed")
class AdapterTest(unittest.TestCase):
    def make_adapter(self, c, output=None):
        def forward(input_ids, attention_mask, use_cache):
            if output is not None:
                return SimpleNamespace(last_hidden_state=output)
            n = input_ids.shape[1]
            hidden = torch.arange(1, n + 1, dtype=torch.float32)[None, :, None].repeat(1, 1, c.dimension)
            return SimpleNamespace(last_hidden_state=hidden)
        model = Mock(side_effect=forward)
        model.eval.return_value = model
        return EmbeddingAdapter(c, FakeTokenizer(), model)

    def test_exact_routes_whitespace_and_no_truncation(self):
        for c in CANDIDATES.values():
            a = self.make_adapter(c)
            for query in (True, False):
                tokens, instruction_length = a.prepare("  한국어\n문서  ", query=query)
                sent, kwargs = a.tokenizer.seen[-2 if query and c.strip_input else -1]
                expected = ("한국어\n문서" if c.strip_input else "  한국어\n문서  ")
                self.assertEqual(sent, (c.query_prefix if query else "") + expected)
                self.assertFalse(kwargs["truncation"])
                self.assertTrue(kwargs["add_special_tokens"])
                self.assertNotIn("max_length", kwargs)
                self.assertEqual(instruction_length > 0, query and c.strip_input)
            self.assertEqual(a.tokenizer.padding_side, c.padding_side)

    def test_empty_and_overflow_never_infer(self):
        for c in CANDIDATES.values():
            a = self.make_adapter(c)
            for text in ("", " \n\t", None):
                with self.assertRaises(EmbeddingHealthError):
                    a.embed_query(text)
            a.tokenizer.forced_length = c.max_length + 1
            with self.assertRaisesRegex(EmbeddingHealthError, "overflow"):
                a.embed_document("text")
            a.model.assert_not_called()
            a.tokenizer.forced_length = c.max_length
            self.assertEqual(len(a.prepare("text", query=False)[0]["input_ids"]), c.max_length)

    def test_pooling_uses_mask_and_excludes_instruction(self):
        for c in CANDIDATES.values():
            hidden = torch.tensor([1., 3., 9., 100.])[None, :, None].repeat(1, 1, c.dimension)
            mask = torch.tensor([[1, 1, 1, 0]])
            pooled = pool_hidden(hidden, mask, c, instruction_length=1)
            expected = {"cls": 1., "last": 9., "mean_without_instruction": 6.}[c.pooling]
            self.assertTrue(torch.equal(pooled, torch.full((c.dimension,), expected)))
        qwen = CANDIDATES["qwen3-embedding-0-6b"]
        hidden = torch.tensor([100., 3., 9.])[None, :, None].repeat(1, 1, qwen.dimension)
        self.assertEqual(pool_hidden(hidden, torch.tensor([[0, 1, 1]]), qwen)[0].item(), 9.)

    def test_normalized_and_repeatable_without_real_weights(self):
        for c in CANDIDATES.values():
            a = self.make_adapter(c)
            for method in (a.embed_query, a.embed_document):
                one, two = method("example"), method("example")
                self.assertEqual(one.shape, (c.dimension,))
                self.assertEqual(one.dtype, np.float32)
                self.assertAlmostEqual(float(np.linalg.norm(one)), 1., places=5)
                np.testing.assert_array_equal(one, two)

    def test_shape_finite_zero_and_norm_errors(self):
        c = CANDIDATES["bge-m3"]
        for vector in (np.ones((1, c.dimension)), np.ones(c.dimension - 1),
                       np.zeros(c.dimension), np.full(c.dimension, np.nan),
                       np.full(c.dimension, np.inf), np.ones(c.dimension)):
            with self.assertRaises(EmbeddingHealthError):
                validate_vector(vector, c.dimension, normalized=True)
        for value in (0., float("nan"), float("inf")):
            a = self.make_adapter(c, torch.full((1, 3, c.dimension), value))
            a.tokenizer.forced_length = 3
            with self.assertRaises(EmbeddingHealthError):
                a.embed_document("x")
        a = self.make_adapter(c, torch.ones(1, 3, c.dimension - 1))
        a.tokenizer.forced_length = 3
        with self.assertRaises(EmbeddingHealthError):
            a.embed_query("x")

    def test_loader_uses_local_snapshot_for_nested_kanana_tokenizer(self):
        import transformers
        c = CANDIDATES["kanana-nano-2-1b-embedding"]
        snapshot = "/tmp/hub/snapshots/" + c.revision
        model = Mock()
        model.to.return_value = model
        model.eval.return_value = model
        model.tokenizer = FakeTokenizer()
        with patch("huggingface_hub.snapshot_download", return_value=snapshot) as download, \
             patch.object(transformers.AutoModel, "from_pretrained", return_value=model) as load, \
             patch.object(transformers.AutoTokenizer, "from_pretrained") as tokenizer:
            a = EmbeddingAdapter.from_cache(c)
        self.assertEqual(download.call_args.kwargs["revision"], c.revision)
        self.assertTrue(download.call_args.kwargs["local_files_only"])
        self.assertEqual(load.call_args.args, (snapshot,))
        self.assertTrue(load.call_args.kwargs["local_files_only"])
        self.assertTrue(load.call_args.kwargs["trust_remote_code"])
        self.assertIs(a.tokenizer, model.tokenizer)
        tokenizer.assert_not_called()


@unittest.skipIf(np is None, "requires requirements-stage1.lock")
class ScreeningTest(unittest.TestCase):
    def adapter(self, *, failure=None, collapse=False, repeat_changed=False):
        inputs = load_inputs()
        c = CANDIDATES["bge-m3"]
        basis = np.eye(3, c.dimension, dtype=np.float32)
        by_query = {q.text: basis[i] for i, q in enumerate(inputs.queries)}
        by_doc = {p.quote: basis[(i + 1) % 3] for i, p in enumerate(inputs.passages)}
        # Deliberately poor but non-tied similarity: quality must not cause FAIL.
        for i, p in enumerate(inputs.passages):
            v = np.zeros(c.dimension, dtype=np.float32)
            v[:3] = [0.1 + i * .04, .3 + i * .05, .8 - i * .03]
            by_doc[p.quote] = v / np.linalg.norm(v)
        calls = []
        def query(text):
            if failure:
                raise failure
            calls.append(text)
            if collapse:
                return basis[0]
            if repeat_changed and len(calls) > len(inputs.queries):
                return basis[1]
            return by_query[text]
        a = SimpleNamespace(candidate=c, embed_query=query,
                            embed_document=lambda t: basis[0] if collapse else by_doc[t])
        return inputs, a

    def test_pass_does_not_depend_on_quality_and_repeat_is_observation(self):
        for changed in (False, True):
            inputs, a = self.adapter(repeat_changed=changed)
            result = screen_in_memory(inputs, a)
            self.assertEqual(result.judgment, "PASS")
            self.assertTrue(any(not d.pair_ordered for d in result.diagnostics))
            self.assertEqual(result.repeated_input_exact, not changed)

    def test_fail_blocked_and_unexpected_infrastructure_are_distinct(self):
        for exc, expected in ((EmbeddingHealthError("non-finite"), "FAIL"),
                              (RuntimeUnavailable("missing snapshot"), "BLOCKED")):
            inputs, a = self.adapter(failure=exc)
            self.assertEqual(screen_in_memory(inputs, a).judgment, expected)
        inputs, a = self.adapter(collapse=True)
        self.assertEqual(screen_in_memory(inputs, a).judgment, "FAIL")
        inputs, a = self.adapter(failure=RuntimeError("unexpected bug"))
        with self.assertRaises(RuntimeError):
            screen_in_memory(inputs, a)

    def test_proxy_rank_margin_na_and_exact_tie(self):
        vectors = [np.array([.4, .9]), np.array([.8, .6]), np.array([.9, .1])]
        passages = [Passage("a" if i < 2 else "b", 0, i, "d", "quote", "topic") for i in range(3)]
        q = Query("a", "q", (0, 1), (2,))
        result = proxy(q, np.array([1., 0.]), vectors, passages)
        self.assertEqual(result.first_relevant_rank, 2)
        self.assertAlmostEqual(result.pair_margin, -.1)
        self.assertFalse(result.pair_ordered)
        na = proxy(replace(q, negative_indices=()), np.array([1., 0.]), vectors, passages)
        self.assertIsNone(na.first_relevant_rank)
        self.assertIsNone(na.negative_score)
        self.assertIsNone(na.pair_margin)
        self.assertIsNone(na.pair_ordered)
        vectors[2] = vectors[1].copy()
        tied = proxy(q, np.array([1., 0.]), vectors, passages)
        self.assertEqual(tied.first_relevant_rank, 1)
        self.assertEqual(tied.pair_margin, 0.)
        self.assertFalse(tied.pair_ordered)


if __name__ == "__main__":
    unittest.main()
