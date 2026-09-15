"""Overflow stays visible and frozen document encoding preserves shared inputs."""
import copy
import unittest

from scripts import c0_tokenizer_preflight as preflight
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import EmbeddingAdapter


def chunk(raw="  가\t나\n ", ordinal=0):
    return dict(chunk_id=f"chunk-{ordinal}", document_id="document", boundary_type="page",
                boundary_identity=1, character_length=len(raw), raw_text=raw)


class Tokenizer:
    def __init__(self, length=3):
        self.length, self.calls = length, []

    def __call__(self, text, **kwargs):
        self.calls.append((text, kwargs))
        return dict(input_ids=[1] * self.length, attention_mask=[1] * self.length)


class PreflightTests(unittest.TestCase):
    def test_cap_inclusive_and_overflow_retained(self):
        chunks = [chunk()]
        for length, readiness, overflow in [(8192, "READY", 0), (8193, "BLOCKED", 1)]:
            tokenizer = Tokenizer(length)
            result = preflight.measure(CANDIDATES["bge-m3"], tokenizer, chunks)
            self.assertEqual(result["token_lengths"], [length])
            self.assertEqual(result["summary"]["overflow_count"], overflow)
            self.assertEqual(result["summary"]["input_readiness"], readiness)
            self.assertIs(tokenizer.calls[0][1]["truncation"], False)

    def test_document_encoding_matches_frozen_adapter_without_model(self):
        chunks = [chunk()]
        original = copy.deepcopy(chunks)
        for candidate in CANDIDATES.values():
            tokenizer = Tokenizer()
            preflight.measure(candidate, tokenizer, chunks)
            adapter = object.__new__(EmbeddingAdapter)
            adapter.candidate, adapter.tokenizer = candidate, tokenizer
            adapter.prepare(chunks[0]["raw_text"], query=False)
            self.assertEqual(tokenizer.calls[0], tokenizer.calls[1])
        self.assertEqual(chunks, original)

    def test_order_and_raw_identity_are_not_interchangeable(self):
        chunks = [chunk(" A ", 0), chunk("B", 1)]
        first = preflight.measure(CANDIDATES["bge-m3"], Tokenizer(), chunks)
        reversed_result = preflight.measure(CANDIDATES["bge-m3"], Tokenizer(), chunks[::-1])
        self.assertNotEqual(first["checked_input_sha256"], reversed_result["checked_input_sha256"])
        changed = copy.deepcopy(chunks)
        changed[0]["raw_text"] = "A"
        self.assertNotEqual(preflight.raw_identity(chunks), preflight.raw_identity(changed))

    def test_p95_ties_and_incomplete_coverage(self):
        chunks = [chunk(ordinal=i) for i in range(20)]
        summary = preflight.summarize(chunks, list(range(1, 19)) + [100, 100], 8192)
        self.assertEqual(summary["p95_tokens"], 100)
        self.assertEqual(summary["max_token_chunk"]["chunk_id"], "chunk-18")
        with self.assertRaises(ValueError):
            preflight.summarize(chunks, [1], 8192)


if __name__ == "__main__":
    unittest.main()
