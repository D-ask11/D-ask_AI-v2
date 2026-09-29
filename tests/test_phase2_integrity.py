"""Phase 2 integrity chain: method result → comparison → manifests → final pairing (P1-04),
plus the canonical environment / execution-order rules of the comparison (P1-02).

Self-contained: a synthetic canonical pair is built in a temporary repository
root from a small synthetic Golden set, corpus package, protocol document,
dependency lock and document texts. Nothing is read from the real repository
data (Golden, corpus, raw sources, parsed text or Phase 1 results), so the
tests run on a bare checkout. Rankings, texts and latency numbers are fixtures,
not benchmark results. Each mutation test changes one thing and checks that the
chain refuses it.
"""
import copy
import json
from pathlib import Path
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
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc

REVISION = "c" * 40
CORPUS_VERSION = "pilot-fixture"
GOLDEN_VERSION = "golden-fixture"

# Synthetic corpus: one superseded revision pair (temporal family) and two other topics.
DOCUMENTS = (
    dict(document_id="cal-old", topic_slug="calendar", supersedes=None,
         text="calendar old revision: camp on day 24"),
    dict(document_id="cal-new", topic_slug="calendar", supersedes="cal-old",
         text="calendar new revision: camp on day 23"),
    dict(document_id="guide", topic_slug="guide",
         supersedes=None, text="admission guide: submit documents online"),
    dict(document_id="fee", topic_slug="fee", supersedes=None, text="fee notice: one course costs 10"),
)


def evidence(document_id, form="TABLE", quote=None):
    item = {"document_id": document_id, "evidence_form": form}
    if quote is not None:
        item["quote"] = quote
    return item


# Synthetic Golden items covering what the comparison reads: single / multi-document
# groups, alternative groups, a quoted LIST evidence, partial evidence, a temporal
# hard negative, and one unanswerable item that must be excluded from scoring.
GOLDEN = (
    dict(id="q-1", query="new revision camp day", question_type="ACADEMIC_SCHEDULE",
         evidence_groups=[{"items": [evidence("cal-new")]}],
         hard_negatives=[{"document_id": "cal-old", "temporal_conflict": True}]),
    dict(id="q-2", query="how to submit documents", question_type="ADMISSION",
         evidence_groups=[{"items": [evidence("guide", "LIST", "submit documents online")]}],
         partial_evidence_items=[{"document_id": "fee"}]),
    dict(id="q-3", query="camp day or guide", question_type="ADMISSION",
         evidence_groups=[{"items": [evidence("cal-new")]}, {"items": [evidence("guide")]}]),
    dict(id="q-4", query="compare camp days", question_type="ACADEMIC_SCHEDULE",
         evidence_groups=[{"items": [evidence("cal-old"), evidence("cal-new")]}]),
    dict(id="q-5", query="dormitory lights out", question_type="STUDENT_LIFE", evidence_groups=[]),
)
EVALUABLE = [item for item in GOLDEN if item["evidence_groups"]]
TEXTS = {document["document_id"]: document["text"] for document in DOCUMENTS}

# Dense control ranking; the hybrid fixture swaps q-1's top two, a Sufficiency@1 LOSS.
DENSE_RANKINGS = {
    "q-1": ["cal-new", "cal-old", "guide", "fee"],
    "q-2": ["guide", "fee", "cal-new", "cal-old"],
    "q-3": ["cal-new", "guide", "cal-old", "fee"],
    "q-4": ["cal-old", "cal-new", "guide", "fee"],
}
CANDIDATE_CONFIG = {"candidate_id": "fixture-embedding", "model": "fixture/model", "revision": "a" * 40,
                    "pooling": "mean", "normalization": "l2"}


def summary(ms):
    return {"count": 240, "p50_ms": ms, "p95_ms": ms + 3, "mean_ms": ms + 1, "max_ms": ms + 4}


def jsonl(records):
    return "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records)


class Pair:
    """Writes a sealed canonical DENSE/HYBRID pair, its comparison and manifests under `root`."""

    def __init__(self, root):
        self.root = root
        corpus_dir = Path(runner.CORPUS_MANIFEST).parent.as_posix()
        self.put(runner.PROTOCOL, "# Fixture protocol\n\n```\nStatus: FROZEN (v1)\n```\n")
        self.put(runner.GOLDEN, jsonl(GOLDEN))
        self.put(runner.CORPUS_MANIFEST, jsonl({k: v for k, v in d.items() if k != "text"} for d in DOCUMENTS))
        self.put(f"{corpus_dir}/corpus-scope.yaml", f"corpus_version: {CORPUS_VERSION}\n")
        self.put(runner.DEPENDENCY_LOCK, "fixture-lock==1\n")
        self.items = copy.deepcopy(EVALUABLE)
        self.texts = dict(TEXTS)
        self.dense_rankings = copy.deepcopy(DENSE_RANKINGS)
        self.hybrid_rankings = copy.deepcopy(DENSE_RANKINGS)
        first = self.hybrid_rankings["q-1"]
        first[0], first[1] = first[1], first[0]

    def put(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def ref(self, relative):
        return {"path": relative, "sha256": integrity.sha256_bytes((self.root / relative).read_bytes())}

    def computation(self, method, rankings):
        scores = metrics.evaluate(self.items, rankings, parsed_texts=self.texts, k_values=runner.K_VALUES)
        component = lambda cid: {"control_id": cid, "implementation": f"fixture.{cid}", "version": "1", "config": {}}
        return {
            "protocol": {**self.ref(runner.PROTOCOL), "version": "v1"},
            "inputs": {"golden": {**self.ref(runner.GOLDEN), "version": GOLDEN_VERSION},
                       "corpus": {**self.ref(runner.CORPUS_MANIFEST), "version": CORPUS_VERSION}},
            "benchmark_series_id": runner.SERIES_ID,
            "candidate": {"candidate_id": CANDIDATE_CONFIG["candidate_id"], "provider": "local",
                          "model": CANDIDATE_CONFIG["model"], "version": CANDIDATE_CONFIG["revision"],
                          "config": CANDIDATE_CONFIG},
            "candidate_guard": {"config_sha256": integrity.digest(CANDIDATE_CONFIG), "exact_match": True},
            "controls": {"parser": component("P0"), "chunking": component("C0"), "search_store": component("S0")},
            "retrieval": {"method": method, "k_values": list(runner.K_VALUES), "k_max": runner.K_MAX,
                          "candidate_depth": None, "sparse": None, "fusion": None} if method == "DENSE" else {
                "method": method, "k_values": list(runner.K_VALUES), "k_max": runner.K_MAX,
                "candidate_depth": 20,
                "sparse": {"scoring_id": runner.FROZEN_HYBRID["scoring_id"], "tokenizer_id": runner.FROZEN_HYBRID["tokenizer_id"],
                           "implementation": "fixture.bm25", "version": "1", "config": {"k1": 1.2, "b": 0.75}},
                "fusion": {"fusion_id": "rrf-k=60", "implementation": "fixture.rrf", "version": "1", "config": {"k": 60}}},
            "code_constants": dict(runner.FROZEN_HYBRID), "components": {}, "chunks": {"chunk_count": len(DOCUMENTS)},
            "evaluation": {"evaluable_item_ids": [item["id"] for item in self.items],
                           "evaluable_item_count": len(self.items),
                           "excluded_items": [{"item_id": item["id"], "reason_code": "UNANSWERABLE",
                                               "blocking_document_ids": [], "detail": None}
                                              for item in GOLDEN if not item["evidence_groups"]],
                           "document_eligibility": [{"document_id": d["document_id"], "eligible": True,
                                                     "reason_code": None, "detail": None}
                                                    for d in sorted(DOCUMENTS, key=lambda d: d["document_id"])]},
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
