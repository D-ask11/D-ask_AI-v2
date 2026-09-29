"""Phase 2 integrity chain: method result → comparison → manifests → final pairing (P1-04),
plus the canonical environment / execution-order rules of the comparison (P1-02).

A synthetic canonical pair is built in a temporary repository root from the real
Golden / corpus / Phase 1 reference (read only). Rankings and latency numbers are
fixtures, not benchmark results. Each mutation test changes one thing and checks
that the chain refuses it.
"""
import copy
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest

try:
    import yaml

    from scripts import phase2_comparison as cmp
    from scripts import phase2_integrity as integrity
    from scripts import phase2_manifest as pm
    from scripts import phase2_runner as runner
    from scripts import phase2_validate as pv
    from scripts import run_manifest as rm
    from scripts import stage2_metrics as metrics
    from scripts.golden_tools import load_items
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc

REPO = integrity.ROOT
REVISION = "c" * 40
COPIED = (runner.PROTOCOL, runner.GOLDEN, runner.CORPUS_MANIFEST,
          "evaluation/corpus/pilot-v0.1/corpus-scope.yaml", runner.DEPENDENCY_LOCK)


def summary(ms):
    return {"count": 240, "p50_ms": ms, "p95_ms": ms + 3, "mean_ms": ms + 1, "max_ms": ms + 4}


class Pair:
    """Writes a sealed canonical DENSE/HYBRID pair, its comparison and manifests under `root`."""

    def __init__(self, root):
        self.root = root
        for relative in COPIED:
            (root / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(REPO / relative, root / relative)
        os.symlink(REPO / "evaluation/corpus/pilot-v0.1/raw", root / "evaluation/corpus/pilot-v0.1/raw")
        reference = json.loads((REPO / runner.PHASE1_REFERENCE).read_text(encoding="utf-8"))["computation"]
        self.reference = reference
        self.items = [i for i in load_items(REPO / runner.GOLDEN) if i["id"] in reference["evaluation"]["evaluable_item_ids"]]
        report = json.loads((REPO / runner.P0_PARSE_REPORT).read_text(encoding="utf-8"))
        self.texts = {d["document_id"]: (REPO / d["text"]["path"]).read_text(encoding="utf-8") for d in report["documents"]}
        self.dense_rankings = {i: [r["document_id"] for r in rows] for i, rows in reference["rankings"].items()}
        self.hybrid_rankings = copy.deepcopy(self.dense_rankings)
        first = self.hybrid_rankings["gd-003"]
        first[0], first[1] = first[1], first[0]

    def ref(self, relative):
        return {"path": relative, "sha256": integrity.sha256_bytes((self.root / relative).read_bytes())}

    def computation(self, method, rankings):
        c = self.reference
        candidate = c["candidate"]
        scores = metrics.evaluate(self.items, rankings, parsed_texts=self.texts, k_values=runner.K_VALUES)
        component = lambda cid: {"control_id": cid, "implementation": f"fixture.{cid}", "version": "1", "config": {}}
        return {
            "protocol": {**self.ref(runner.PROTOCOL), "version": "v1"},
            "inputs": {"golden": {**self.ref(runner.GOLDEN), "version": "golden-v1"},
                       "corpus": {**self.ref(runner.CORPUS_MANIFEST), "version": "pilot-v0.1"}},
            "benchmark_series_id": runner.SERIES_ID,
            "candidate": {"candidate_id": candidate["candidate_id"], "provider": "local",
                          "model": candidate["model"], "version": candidate["revision"], "config": candidate["config"]},
            "candidate_guard": {"config_sha256": candidate["config_sha256"], "exact_match": True},
            "controls": {"parser": component("P0"), "chunking": component("C0"), "search_store": component("S0")},
            "retrieval": {"method": method, "k_values": list(runner.K_VALUES), "k_max": runner.K_MAX,
                          "candidate_depth": None, "sparse": None, "fusion": None} if method == "DENSE" else {
                "method": method, "k_values": list(runner.K_VALUES), "k_max": runner.K_MAX,
                "candidate_depth": 20,
                "sparse": {"scoring_id": runner.FROZEN_HYBRID["scoring_id"], "tokenizer_id": runner.FROZEN_HYBRID["tokenizer_id"],
                           "implementation": "fixture.bm25", "version": "1", "config": {"k1": 1.2, "b": 0.75}},
                "fusion": {"fusion_id": "rrf-k=60", "implementation": "fixture.rrf", "version": "1", "config": {"k": 60}}},
            "code_constants": dict(runner.FROZEN_HYBRID), "components": {}, "chunks": {"chunk_count": 159},
            "evaluation": {"evaluable_item_ids": c["evaluation"]["evaluable_item_ids"],
                           "evaluable_item_count": len(self.items), "excluded_items": c["evaluation"]["excluded_items"],
                           "document_eligibility": c["evaluation"]["document_eligibility"]},
            "queries": {i["id"]: {"sha256": integrity.sha256_bytes(i["query"].encode())} for i in self.items},
            "rankings": {i: [{"document_id": d, "chunk_id": "c", "score": 1.0 / r} for r, d in enumerate(ranking, 1)]
                         for i, ranking in rankings.items()},
            "legs": None if method == "DENSE" else {
                i: {"dense": [{"document_id": d, "chunk_id": "c", "score": 0.5} for d in self.dense_rankings[i]],
                    "sparse": [{"document_id": d, "chunk_id": "c", "score": 1.0} for d in ranking]}
                for i, ranking in rankings.items()},
            "metrics": runner.serialize_metrics(scores),
        }

    def environment(self):
        lock = self.ref(runner.DEPENDENCY_LOCK)
        return {"os": "Linux-fixture", "architecture": "x86_64", "cpu": "cpu-fixture", "logical_cpus": 32,
                "memory_total_bytes": 134794547200, "python": "3.12.14", "dependency_lock": lock,
                "packages": {"torch": "fixture"}, "torch_num_threads": 24, "torch_num_interop_threads": 24,
                "device": "cuda", "accelerator": "NVIDIA GeForce RTX 4090",
                "accelerator_detail": "NVIDIA GeForce RTX 4090, fixture", "pdftotext": "pdftotext fixture",
                "other_gpu_compute_processes_at_start": ""}

    def run_artifact(self, method, rankings, predecessor=None, ms=15.0):
        return {
            "schema_version": integrity.RUN_SCHEMA, "kind": integrity.RUN_KIND, "run_class": "CANONICAL",
            "run_id": f"p2-{method.lower()}-kanana-c0-{REVISION[:8]}", "stage": integrity.STAGE, "method": method,
            "computation": self.computation(method, rankings),
            "execution": {"series_id": runner.SERIES_ID, "method_order": ["DENSE", "HYBRID"],
                          "position": 1 if method == "DENSE" else 2, "predecessor": predecessor},
            "environment_guard": {"reference_profile": {"gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]]},
                                  "mismatches": [], "passed": True},
            "latency": {"warm": {"retrieval": {str(k): summary(ms) for k in runner.K_VALUES}}},
            "environment": self.environment(),
            "provenance": {"source_revision": REVISION, "working_tree_dirty": False,
                           "source_snapshot": {"head": REVISION}},
        }

    def write(self, relative, artifact, seal=integrity.seal_run):
        data = integrity.canonical_bytes(seal(artifact) if seal else artifact)
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def build(self):
        results = "evaluation/results"
        self.dense = self.write(f"{results}/p2-dense-kanana-c0-{REVISION[:8]}.json",
                                self.run_artifact("DENSE", self.dense_rankings))
        dense_bytes = self.dense.read_bytes()
        identity = integrity.run_identity(integrity.path_label(self.dense, self.root), dense_bytes,
                                          json.loads(dense_bytes))
        self.hybrid = self.write(f"{results}/p2-hybrid-kanana-c0-{REVISION[:8]}.json",
                                 self.run_artifact("HYBRID", self.hybrid_rankings, identity, ms=15.2))
        self.comparison = self.write(f"{results}/p2-comparison-{REVISION[:8]}.json",
                                     cmp.compare(self.dense, self.hybrid, self.root), seal=None)
        self.manifests = {}
        for side, result in (("dense", self.dense), ("hybrid", self.hybrid)):
            manifest, _ = pm.build(result, root=self.root, created_at="2026-01-01T00:00:00Z")
            path = self.root / "evaluation/manifests" / f"run-{manifest['run_id']}.yaml"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(yaml.safe_dump(manifest, sort_keys=False, allow_unicode=True), encoding="utf-8")
            self.manifests[side] = path
        return self

    def pair_errors(self):
        return pv.validate_pair(self.manifests["dense"], self.manifests["hybrid"], self.comparison, root=self.root)


def rewrite(path, mutate, seal=None):
    """Load a sealed artifact, mutate it, and write canonical bytes (optionally re-sealed)."""
    value = json.loads(Path(path).read_bytes())
    mutate(value)
    Path(path).write_bytes(integrity.canonical_bytes(seal(value) if seal else value))


class Phase2IntegrityChainTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.pair = Pair(Path(tmp.name)).build()

    def assertRejects(self, fragment, function, *args):
        with self.assertRaises(integrity.IntegrityError) as caught:
            function(*args)
        self.assertIn(fragment, str(caught.exception))

    def test_valid_pair(self):
        self.assertEqual(self.pair.pair_errors(), [])
        self.assertEqual(cmp.verify_comparison(self.pair.comparison, self.pair.root)["decision"]["case"], "C")

    # 1. computation_sha256 zeroed (payload re-sealed by the forger) -> comparison refuses
    def test_zeroed_computation_checksum_rejected(self):
        def zero(v):
            v["computation_sha256"] = "0" * 64
            v["payload_sha256"] = integrity.digest({k: x for k, x in v.items() if k != "payload_sha256"})
        rewrite(self.pair.dense, zero)
        self.assertRejects("computation_sha256", cmp.compare, self.pair.dense, self.pair.hybrid, self.pair.root)

    # 2. metric payload changed, checksums kept -> refused
    def test_metric_change_under_old_checksum_rejected(self):
        rewrite(self.pair.hybrid, lambda v: v["computation"]["metrics"].update(mrr=1.0))
        self.assertRejects("computation_sha256", cmp.compare, self.pair.dense, self.pair.hybrid, self.pair.root)

    def test_latency_change_under_old_checksum_rejected(self):
        rewrite(self.pair.hybrid, lambda v: v["latency"]["warm"]["retrieval"]["5"].update(p95_ms=1.0))
        self.assertRejects("payload_sha256", cmp.compare, self.pair.dense, self.pair.hybrid, self.pair.root)

    def test_non_canonical_bytes_rejected(self):
        data = json.loads(self.pair.dense.read_bytes())
        self.pair.dense.write_text(json.dumps(data), encoding="utf-8")
        self.assertRejects("canonical serialization", cmp.compare, self.pair.dense, self.pair.hybrid, self.pair.root)

    # 3. method file bytes changed -> manifest validation refuses, even with a fresh manifest hash
    def test_changed_result_file_fails_manifest_validation(self):
        rewrite(self.pair.hybrid, lambda v: v["computation"]["metrics"].update(mrr=1.0))
        errors = rm.validate_manifest(self.pair.manifests["hybrid"], root=self.pair.root)
        self.assertTrue(any("RM11" in e and "SHA-256 mismatch" in e for e in errors), errors)
        manifest = rm.load(self.pair.manifests["hybrid"])
        manifest["artifacts"]["result_sha256"] = integrity.sha256_bytes(self.pair.hybrid.read_bytes())
        self.pair.manifests["hybrid"].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        errors = rm.validate_manifest(self.pair.manifests["hybrid"], root=self.pair.root)
        self.assertTrue(any("P2 result integrity" in e for e in errors), errors)

    def test_emitter_refuses_a_modified_result(self):
        rewrite(self.pair.hybrid, lambda v: v["computation"]["metrics"].update(mrr=1.0))
        self.assertRejects("computation_sha256", pm.build, self.pair.hybrid)

    # 4. comparison metric / decision changed -> comparison validator refuses
    def test_changed_comparison_decision_rejected(self):
        rewrite(self.pair.comparison, lambda v: v["decision"].update(decision="HYBRID SUPPORTED", case="A"))
        self.assertRejects("comparison_sha256", cmp.verify_comparison, self.pair.comparison, self.pair.root)

    def test_resealed_forged_comparison_rejected_by_recomputation(self):
        rewrite(self.pair.comparison, lambda v: v["aggregate"]["metrics"]["mrr"].update(hybrid=1.0),
                seal=integrity.seal_comparison)
        self.assertRejects("does not recompute", cmp.verify_comparison, self.pair.comparison, self.pair.root)
        self.assertTrue(any("comparison" in e for e in self.pair.pair_errors()))

    # 5. comparison pointing at another hybrid run -> final pairing refuses
    def test_comparison_of_another_hybrid_run_rejected(self):
        other = self.pair.root / "evaluation/other/p2-hybrid-kanana-c0-cccccccc.json"
        artifact = json.loads(self.pair.hybrid.read_bytes())
        artifact["latency"]["warm"]["retrieval"]["5"]["p95_ms"] = 99.0
        self.pair.write(other.relative_to(self.pair.root).as_posix(), artifact)
        self.pair.comparison.unlink()
        self.pair.write(self.pair.comparison.relative_to(self.pair.root).as_posix(),
                        cmp.compare(self.pair.dense, other, self.pair.root), seal=None)
        errors = self.pair.pair_errors()
        self.assertTrue(any("comparison hybrid result" in e for e in errors), errors)

    # 6. manifests and comparison disagree on the source revision -> refused
    def test_source_revision_mismatch_rejected(self):
        manifest = rm.load(self.pair.manifests["hybrid"])
        manifest["environment"]["source_revision"] = "d" * 40
        self.pair.manifests["hybrid"].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        errors = self.pair.pair_errors()
        self.assertTrue(any("source" in e for e in errors), errors)

    def test_comparison_source_revision_forgery_rejected(self):
        rewrite(self.pair.comparison, lambda v: v.update(source_revision="d" * 40), seal=integrity.seal_comparison)
        self.assertRejects("does not recompute", cmp.verify_comparison, self.pair.comparison, self.pair.root)


class Phase2CanonicalComparisonRulesTest(unittest.TestCase):
    """P1-02: a canonical comparison is refused, not downgraded, on these."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.pair = Pair(Path(tmp.name)).build()

    def mutate_hybrid(self, mutate):
        rewrite(self.pair.hybrid, mutate, seal=integrity.seal_run)

    def refused(self, fragment):
        with self.assertRaises(integrity.IntegrityError) as caught:
            cmp.compare(self.pair.dense, self.pair.hybrid, self.pair.root)
        self.assertIn(fragment, str(caught.exception))

    def test_runtime_mismatch(self):
        self.mutate_hybrid(lambda v: v["environment"].update(python="3.12.15"))
        self.refused("different environments")

    def test_hardware_mismatch(self):
        self.mutate_hybrid(lambda v: v["environment"].update(accelerator="NVIDIA A100"))
        self.refused("different environments")

    def test_guard_failure(self):
        self.mutate_hybrid(lambda v: v["environment_guard"].update(passed=False))
        self.refused("reference-environment and GPU guard")

    def test_missing_predecessor(self):
        self.mutate_hybrid(lambda v: v["execution"].update(predecessor=None))
        self.refused("does not name its predecessor")

    def test_predecessor_is_another_dense_file(self):
        self.mutate_hybrid(lambda v: v["execution"]["predecessor"].update(sha256="0" * 64))
        self.refused("predecessor is not this A result")

    def test_reversed_order(self):
        self.mutate_hybrid(lambda v: v["execution"].update(position=1))
        self.refused("not the second run")

    def test_diagnostic_mismatch_is_recorded_not_hidden(self):
        for path in (self.pair.dense, self.pair.hybrid):
            rewrite(path, lambda v: v.update(run_class="DIAGNOSTIC"), seal=integrity.seal_run)
        dense = json.loads(self.pair.dense.read_bytes())
        identity = integrity.run_identity(integrity.path_label(self.pair.dense, self.pair.root),
                                          self.pair.dense.read_bytes(), dense)
        self.mutate_hybrid(lambda v: (v["environment"].update(python="3.12.15"),
                                      v["execution"].update(predecessor=identity)))
        result = cmp.compare(self.pair.dense, self.pair.hybrid, self.pair.root)
        self.assertFalse(result["fairness"]["latency_comparable"])
        self.assertEqual(result["decision"]["latency"], "LATENCY_NOT_ACCEPTABLE")


if __name__ == "__main__":
    unittest.main()
