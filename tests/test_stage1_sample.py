import hashlib
import json
import random
import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import stage1_sample as sample
from scripts.corpus_tools import load_manifest
from scripts.golden_tools import load_items


class Stage1SampleTest(unittest.TestCase):
    def test_published_artifact_matches_selection_and_preserves_golden(self):
        before = sample.GOLDEN.read_bytes()
        artifact, diagnostics = sample.build_sample()
        self.assertTrue(sample.ARTIFACT.is_file())
        self.assertEqual(sample.ARTIFACT.read_bytes(), sample.serialize(artifact))
        self.assertEqual(json.loads(sample.ARTIFACT.read_bytes()), artifact)
        self.assertEqual(sample.DIAGNOSTICS.read_bytes(), sample.serialize(diagnostics))
        self.assertEqual(diagnostics["sample_sha256"], hashlib.sha256(sample.ARTIFACT.read_bytes()).hexdigest())
        self.assertEqual(diagnostics["source_corpus_manifest_sha256"],
                         hashlib.sha256((sample.CORPUS / "manifest.jsonl").read_bytes()).hexdigest())
        selected = artifact["selected_item_ids"]
        self.assertEqual(selected, ["gd-008", "gd-009", "gd-012"])
        self.assertEqual(len(selected), len(set(selected)))
        self.assertEqual(artifact["selected_item_count"], len(selected))
        items = {i["id"]: i for i in load_items(sample.GOLDEN)}
        self.assertTrue(set(selected) <= items.keys())
        self.assertEqual(diagnostics["eligible_item_ids"], ["gd-008", "gd-009", "gd-012", "gd-013"])
        self.assertTrue(set(selected) <= set(diagnostics["eligible_item_ids"]))
        for identity in selected:
            self.assertTrue(items[identity]["evidence_groups"])
            self.assertTrue(any(e.get("quote", "").strip() for g in items[identity]["evidence_groups"] for e in g["items"]))
        self.assertEqual(diagnostics["coverage_universe"], [
            "evidence_form:LIST", "evidence_form:PROSE",
            "topic_slug:admission-guide", "topic_slug:afterschool-fee",
        ])
        self.assertEqual([t["new_tags"] for t in diagnostics["selection_trace"]], [
            ["evidence_form:LIST", "topic_slug:afterschool-fee"],
            ["evidence_form:PROSE"], ["topic_slug:admission-guide"],
        ])
        self.assertEqual(len(diagnostics["exclusions"]), 11)
        self.assertEqual(sum(reason == "unanswerable" for reason in diagnostics["exclusions"].values()), 3)
        self.assertEqual(artifact["source_golden_version"], "golden-v1")
        self.assertEqual(artifact["source_golden_sha256"], hashlib.sha256(before).hexdigest())
        self.assertEqual(hashlib.sha256(before).hexdigest(),
                         "99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32")
        self.assertEqual(sample.GOLDEN.read_bytes(), before)
        self.assertEqual(sample.serialize(sample.build_sample()[0]), sample.serialize(artifact))
        self.assertEqual(set(artifact), {"sample_id", "sample_version", "source_golden_version",
                                       "source_golden_sha256", "selection_protocol_reference",
                                       "selected_item_ids", "selected_item_count"})

    def test_bounded_input_orders_have_same_greedy_result(self):
        documents = {r["document_id"]: r for r in load_manifest(sample.CORPUS)}
        pool, _ = sample.coverage_pool(load_items(sample.GOLDEN), documents)
        expected = sample.greedy_select(pool)
        entries = list(pool.items())
        rng = random.Random(20260913)
        for _ in range(200):
            rng.shuffle(entries)
            self.assertEqual(sample.greedy_select(dict(entries)), expected)
        covered = set().union(*(pool[i] for i in expected[0]))
        self.assertEqual(covered, set().union(*pool.values()))

    def test_greedy_prioritizes_gain_then_id_and_stops_at_coverage(self):
        pool = {"a": {"x"}, "z": {"x", "y"}, "c": {"q"}, "b": {"q"}}
        self.assertEqual(sample.greedy_select(pool)[0], ["z", "b"])
        self.assertEqual(sample.greedy_select({}), ([], []))

    def test_tags_use_all_sufficient_topics_but_only_quoted_forms(self):
        item = {"id": "synthetic", "evidence_groups": [
            {"items": [{"document_id": "a", "evidence_form": "LIST", "quote": "verified"},
                       {"document_id": "b", "evidence_form": "TABLE"}]},
            {"items": [{"document_id": "c", "evidence_form": "PROSE", "quote": "verified"}]},
        ], "hard_negatives": [{"temporal_conflict": True}]}
        pool, exclusions = sample.coverage_pool([item], {k: {"topic_slug": k} for k in "abc"})
        self.assertEqual(exclusions, {})
        self.assertEqual(pool["synthetic"], {"topic_slug:a", "topic_slug:b", "topic_slug:c",
                         "evidence_form:LIST", "evidence_form:PROSE", "TEMPORAL_CONFLICT_PRESENT",
                         "MULTI_DOCUMENT_GROUP", "MULTI_GROUP"})

    def test_changed_publication_bytes_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            changed = Path(directory) / "changed.jsonl"
            changed.write_bytes(sample.GOLDEN.read_bytes() + b"\n")
            with patch.object(sample, "GOLDEN", changed):
                with self.assertRaisesRegex(ValueError, "publication identity changed"):
                    sample.build_sample()

    def test_changed_corpus_identity_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            corpus = Path(directory)
            (corpus / "manifest.jsonl").write_bytes((sample.CORPUS / "manifest.jsonl").read_bytes() + b"\n")
            with patch.object(sample, "CORPUS", corpus):
                with self.assertRaisesRegex(ValueError, "publication identity changed"):
                    sample.build_sample()

    def test_failed_validators_and_empty_pool_fail_closed(self):
        with patch.object(sample, "validate", return_value=["missing raw source"]):
            with self.assertRaisesRegex(ValueError, "corpus validation failed"):
                sample.build_sample()
        with patch.object(sample, "inspect_dataset", return_value={"canonical_valid": False}):
            with self.assertRaisesRegex(ValueError, "canonical Golden validation failed"):
                sample.build_sample()
        with patch.object(sample, "coverage_pool", return_value=({}, {})):
            with self.assertRaisesRegex(ValueError, "no eligible item"):
                sample.build_sample()

    def test_cli_writes_and_checks_both_files_and_preserves_them_on_input_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            artifact = Path(directory) / "sample.json"
            diagnostics = Path(directory) / "diagnostics.json"
            with patch.object(sample, "ARTIFACT", artifact), patch.object(sample, "DIAGNOSTICS", diagnostics):
                def run(check=False):
                    with patch("sys.argv", ["stage1_sample.py"] + (["--check"] if check else [])), \
                         contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                        return sample.main()

                self.assertEqual(run(), 0)
                before = artifact.read_bytes(), diagnostics.read_bytes()
                self.assertEqual(run(check=True), 0)
                with patch.object(sample, "coverage_pool", return_value=({}, {})):
                    self.assertEqual(run(), 1)
                self.assertEqual((artifact.read_bytes(), diagnostics.read_bytes()), before)
                for path in (artifact, diagnostics):
                    with self.subTest(path=path.name):
                        original = path.read_bytes()
                        path.write_bytes(original + b"\n")
                        self.assertEqual(run(check=True), 1)
                        self.assertEqual(path.read_bytes(), original + b"\n")
                        path.unlink()
                        self.assertEqual(run(check=True), 1)
                        self.assertFalse(path.exists())
                        path.write_bytes(original)


if __name__ == "__main__":
    unittest.main()
