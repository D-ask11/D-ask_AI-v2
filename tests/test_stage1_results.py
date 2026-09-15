"""Contract tests only: synthetic scores; no embedding inference or download."""
import copy
from dataclasses import replace
import hashlib
import itertools
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import stage1_results as results
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_screening import (
    Passage, Proxy, Query, ScreeningComputation, identity_key, load_inputs, rank_passages, proxy,
)


class RankingTest(unittest.TestCase):
    def test_score_order_and_exact_multiple_ties_all_permutations(self):
        rows = [((name, 0, 0, "doc"), score) for name, score in
                (("z", .8), ("b", .8), ("a", .8), ("c", .9), ("d", .1))]
        expected = tuple(rows[i] for i in (3, 2, 1, 0, 4))
        for permutation in itertools.permutations(rows):
            self.assertEqual(rank_passages(permutation), expected)

    def test_no_epsilon_and_no_implicit_numeric_index_sort(self):
        rows = [(("a", i, 0, "doc"), 1.) for i in (2, 10)]
        self.assertEqual(rank_passages(rows)[0][0][1], 10)
        rows[0] = (rows[0][0], 1.0000000000000002)
        self.assertEqual(rank_passages(rows)[0], rows[0])

    def test_duplicate_identity_and_nonfinite_rejected(self):
        row = (("a", 0, 0, "d"), 1.)
        with self.assertRaises(ValueError):
            rank_passages([row, row])
        for score in (float("nan"), float("inf"), float("-inf"), True):
            with self.assertRaises(ValueError):
                rank_passages([(row[0], score)])

    def test_positive_above_below_and_ties_in_final_total_order(self):
        import numpy as np
        passages = tuple(Passage(s, 0, 0, "doc", "quote", "topic") for s in ("a", "b", "c", "d"))
        query = Query("b", "query", (1, 3), (0, 2))
        for scores, rank, ordered in (([.1, .9, .2, .3], 1, True),
                                     ([.9, .1, .8, .2], 3, False),
                                     ([.8, .8, .8, .8], 2, False)):
            vectors = [np.array([s, 0.]) for s in scores]
            actual = proxy(query, np.array([1., 0.]), vectors, passages)
            self.assertEqual(actual.first_relevant_rank, rank)
            self.assertEqual(actual.pair_ordered, ordered)
            permutation = (3, 2, 0, 1)
            changed = replace(query, positive_indices=tuple(permutation.index(i) for i in query.positive_indices),
                              negative_indices=tuple(permutation.index(i) for i in query.negative_indices))
            self.assertEqual(proxy(changed, np.array([1., 0.]), [vectors[i] for i in permutation],
                                   [passages[i] for i in permutation]), actual)


class ResultTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs = load_inputs()

    def make(self, status="PASS", *, inputs=None):
        inputs = inputs or self.inputs
        def ref(path):
            return dict(path=path, sha256=hashlib.sha256((results.sample.ROOT / path).read_bytes()).hexdigest())
        diagnostics = []
        if status == "PASS":
            for q in inputs.queries:
                # Synthetic exact ties; these are not candidate measurements.
                rows = [(inputs.passages[i].identity, .5) for i in q.positive_indices + q.negative_indices]
                r = results.expected_row(q, inputs, rows)
                diagnostics.append(Proxy(q.item_id, r["first_relevant_rank"], r["positive_score"],
                                         r["negative_score"], r["pair_margin"], r["pair_ordered"],
                                         rank_passages(rows)))
        computation = ScreeningComputation(status, None if status == "PASS" else "synthetic failure",
                                            tuple(diagnostics), True if status == "PASS" else None)
        return results.build_result(inputs, CANDIDATES["bge-m3"], computation,
            environment=dict(os="test", architecture="test", python="3.10.12",
                             dependency_lock=ref("requirements-stage1.lock"), cpu="synthetic",
                             accelerator=None, available_memory_bytes=0),
            provenance=dict(source_revision="a" * 40, working_tree_dirty=False, dirty_patch=None,
                            benchmark_plan=ref("docs/evaluation/retrieval-benchmark-plan.md"),
                            observed_at="synthetic fixture; never executed"),
            operational_observations=[dict(name=name, unit=unit, value=None, reason="synthetic fixture")
                                      for name, unit in results.OBSERVATIONS.items()],
            external_observation=dict(records=[], reason="synthetic fixture"))

    def test_pass_fail_blocked_roundtrip_bytes_sha_and_no_raw_text(self):
        for status in ("PASS", "FAIL", "BLOCKED"):
            value = self.make(status)
            encoded = results.serialize(value)
            self.assertEqual(encoded, results.serialize(json.loads(encoded)))
            self.assertEqual(encoded, results.serialize(self.make(status)))
            self.assertEqual(results.artifact_sha256(value), hashlib.sha256(encoded).hexdigest())
            self.assertEqual(results.artifact_sha256(value), results.artifact_sha256(self.make(status)))
            self.assertEqual(value["status"], status)
            for q in self.inputs.queries:
                self.assertNotIn(q.text, encoded.decode())
            for p in self.inputs.passages:
                self.assertNotIn(p.quote, encoded.decode())
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "fixture.json"
                path.write_bytes(encoded)
                self.assertEqual(results.read_result(path), value)

    def test_input_reordering_preserves_bytes_and_hash(self):
        n = len(self.inputs.passages)
        changed = replace(self.inputs, passages=tuple(reversed(self.inputs.passages)),
                          queries=tuple(replace(q, positive_indices=tuple(n-1-i for i in reversed(q.positive_indices)),
                                                negative_indices=tuple(n-1-i for i in reversed(q.negative_indices)))
                                        for q in reversed(self.inputs.queries)))
        self.assertEqual(results.serialize(self.make()), results.serialize(self.make(inputs=changed), inputs=changed))

    def test_invalid_status_unknown_fields_and_health_combinations(self):
        for status in ("COMPLETED", "FAILED", "pass", None, 1):
            value = self.make()
            value["status"] = status
            with self.assertRaises(ValueError):
                results.serialize(value)
        for mutate in (lambda r: r.update(query="raw"),
                       lambda r: r["health"].update(status="FAIL"),
                       lambda r: r["health"].update(repeated_input_exact=None),
                       lambda r: r.update(error={"code": "x", "detail": "x"}),
                       lambda r: r["candidate"].update(revision="main"),
                       lambda r: r["candidate"].update(config_sha256="0"*64),
                       lambda r: r["sample"].update(sha256="0"*64),
                       lambda r: r["source_golden"].update(sha256="0"*64),
                       lambda r: r["provenance"].update(working_tree_dirty=True),
                       lambda r: r["environment"]["dependency_lock"].update(sha256="0"*64)):
            value = self.make()
            mutate(value)
            with self.assertRaises(ValueError):
                results.serialize(value)
        for status in ("FAIL", "BLOCKED"):
            value = self.make(status)
            value["error"] = None
            with self.assertRaises(ValueError):
                results.serialize(value)

    def test_tampered_ranking_metrics_pool_and_aggregates_rejected(self):
        for mutate in (lambda r: r["per_item"].pop(),
                       lambda r: r["per_item"][0].update(first_relevant_rank=99),
                       lambda r: r["per_item"][0]["ranked_passages"].reverse(),
                       lambda r: r["per_item"][0]["ranked_passages"].pop(),
                       lambda r: r["per_item"][0]["ranked_passages"][0].update(score=float("nan")),
                       lambda r: r["per_item"][0]["positive_passage_identities"][0].__setitem__(1, 99),
                       lambda r: r["per_item"][0].update(pair_ordered=True),
                       lambda r: r["aggregate_proxy"].update(pair_ordered_rate=1)):
            value = self.make()
            mutate(value)
            with self.assertRaises(ValueError):
                results.serialize(value)

    def test_no_negative_and_not_computed_keep_explicit_nulls(self):
        inputs = replace(self.inputs, queries=tuple(replace(q, negative_indices=()) for q in self.inputs.queries))
        value = self.make(inputs=inputs)
        self.assertEqual(value["aggregate_proxy"]["evaluable_count"], 0)
        self.assertIsNone(value["aggregate_proxy"]["pair_ordered_rate"])
        for row in value["per_item"]:
            self.assertEqual(row["reason"], "NO_ELIGIBLE_NEGATIVE")
            self.assertIsNone(row["first_relevant_rank"])
            self.assertTrue(row["ranked_passages"])
        value = self.make("BLOCKED")
        self.assertEqual(value["aggregate_proxy"]["not_computed_count"], len(self.inputs.queries))
        self.assertTrue(all(r["reason"] == "NOT_COMPUTED" for r in value["per_item"]))

    def test_noncanonical_json_and_duplicate_keys_rejected(self):
        value = self.make()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.json"
            for data in (json.dumps(value).encode(), results.serialize(value) + b"\n",
                         results.serialize(value).replace(b'"schema_version": "1",',
                                                         b'"schema_version": "1", "schema_version": "1",')):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    results.read_result(path)

    def test_exclusive_write_and_path_boundary(self):
        value = self.make()
        # Redirect only publication root; validation still uses real fixture references.
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(results.sample, "ROOT", Path(directory)), \
                patch.object(results, "serialize", return_value=results.canonical_bytes(value)):
            path = "evaluation/results/test.json"
            digest = results.write_result(path, value)
            self.assertEqual(digest, hashlib.sha256((Path(directory) / path).read_bytes()).hexdigest())
            with self.assertRaises(FileExistsError):
                results.write_result(path, value)
            for bad in ("evaluation/other.json", "evaluation/results/../other.json", "/tmp/result.json"):
                with self.assertRaises(ValueError):
                    results.write_result(bad, value)
            (Path(directory) / "evaluation/results/escape").symlink_to("/tmp", target_is_directory=True)
            with self.assertRaises(ValueError):
                results.write_result("evaluation/results/escape/result.json", value)


if __name__ == "__main__":
    unittest.main()
