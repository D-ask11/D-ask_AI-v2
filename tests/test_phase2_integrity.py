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
import contextlib
import copy
import functools
import io
import json
import operator
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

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

    def __init__(self, root, revision=REVISION, series=None):
        self.root = root
        self.revision = revision
        self.series = runner.SERIES_ID if series is None else series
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
            "benchmark_series_id": self.series,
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
            "run_id": f"p2-{method.lower()}-kanana-c0-{self.revision[:8]}", "stage": integrity.STAGE,
            "method": method, "computation": self.computation(method, rankings),
            "execution": {"series_id": self.series, "method_order": ["DENSE", "HYBRID"],
                          "position": 1 if method == "DENSE" else 2, "predecessor": predecessor},
            "environment_guard": {"reference_profile": {"gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]]},
                                  "mismatches": [], "passed": True},
            "latency": {"warm": {"retrieval": {str(k): summary(ms) for k in runner.K_VALUES}}},
            "environment": self.environment(),
            "provenance": {"source_revision": self.revision, "working_tree_dirty": False,
                           "source_snapshot": {"head": self.revision}},
        }

    def write(self, relative, artifact, seal=integrity.seal_run):
        data = integrity.canonical_bytes(seal(artifact) if seal else artifact)
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def build(self):
        results = "evaluation/results"
        rev8 = self.revision[:8]
        self.dense = self.write(f"{results}/p2-dense-kanana-c0-{rev8}.json",
                                self.run_artifact("DENSE", self.dense_rankings))
        dense_bytes = self.dense.read_bytes()
        identity = integrity.run_identity(integrity.path_label(self.dense, self.root), dense_bytes,
                                          json.loads(dense_bytes))
        self.hybrid = self.write(f"{results}/p2-hybrid-kanana-c0-{rev8}.json",
                                 self.run_artifact("HYBRID", self.hybrid_rankings, identity, ms=15.2))
        self.comparison = self.write(f"{results}/p2-comparison-{rev8}.json",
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
        return pv.validate_pair(
            self.manifests["dense"], self.manifests["hybrid"], self.comparison,
            root=self.root, git_blob_reader=lambda root, _revision, path: (Path(root) / path).read_bytes(),
        )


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


# The slice that broke the first canonical pairing (3550cbfa): eight items, the
# fourth first relevant at rank 3. Python 3.10 `sum()` (left to right) and 3.12
# `sum()` (compensated) disagree in the last bit on exactly these values.
DRIFT_RECIPROCAL_RANKS = (1.0, 1.0, 1.0, 1 / 3, 1.0, 1.0, 1.0, 1.0)
DRIFT_MEAN = 0.9166666666666666  # math.fsum(DRIFT_RECIPROCAL_RANKS) / 8, correctly rounded
LEFT_TO_RIGHT_MEAN = 0.9166666666666667  # what Python 3.10 built-in sum() gives


def left_to_right_sum(values, start=0):
    """Pre-3.12 built-in `sum()` over floats: plain left-to-right addition."""
    return functools.reduce(operator.add, values, start)


def drift_rows():
    hybrid_rr = (1.0, 1.0, 0.5, 0.5, 1.0, 1.0, 1.0, 1.0)
    return [{"item_id": f"d-{n}", "slices": ["TAG"], "outcome": "TIE",
             "vector_dense": [int(rr == 1.0), 1, 1, int(rr == 1.0), 1, 1, rr],
             "vector_hybrid": [int(h == 1.0), 1, 1, int(h == 1.0), 1, 1, h]}
            for n, (rr, h) in enumerate(zip(DRIFT_RECIPROCAL_RANKS, hybrid_rr), 1)]


class SliceMeanDeterminismTest(unittest.TestCase):
    """Slice means must not depend on the interpreter's built-in float sum()."""

    def test_fixture_is_adversarial(self):
        self.assertEqual(left_to_right_sum(DRIFT_RECIPROCAL_RANKS) / 8, LEFT_TO_RIGHT_MEAN)
        self.assertNotEqual(LEFT_TO_RIGHT_MEAN, DRIFT_MEAN)

    def test_slice_means_are_correctly_rounded(self):
        means = cmp.slice_summary(drift_rows())["TAG"]["means"]
        self.assertEqual(means, {
            "sufficiency@1": {"dense": 0.875, "hybrid": 0.75},
            "sufficiency@3": {"dense": 1.0, "hybrid": 1.0},
            "sufficiency@5": {"dense": 1.0, "hybrid": 1.0},
            "reciprocal_rank": {"dense": DRIFT_MEAN, "hybrid": 0.875},
        })

    def test_slice_means_do_not_use_builtin_float_sum(self):
        # Python 3.12 sum() equals fsum on these values, so a regression to sum()
        # would pass on 3.12 alone; shadowing it with the 3.10 behaviour exposes it.
        expected = cmp.slice_summary(drift_rows())
        with mock.patch.object(cmp, "sum", left_to_right_sum, create=True):
            self.assertEqual(cmp.slice_summary(drift_rows()), expected)


CROSS_RUNTIME_ENV = "PHASE2_CROSS_RUNTIME_PYTHONS"
REPO = Path(__file__).resolve().parents[1]
CHILD = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from scripts import phase2_comparison as cmp, phase2_integrity as integrity
root, mode, *paths = Path(sys.argv[2]), sys.argv[3], *sys.argv[4:]
if mode == "compare":
    sys.stdout.buffer.write(integrity.canonical_bytes(cmp.compare(Path(paths[0]), Path(paths[1]), root)))
else:
    cmp.verify_comparison(Path(paths[0]), root)
"""


def interpreter_version(executable):
    out = subprocess.run([executable, "-I", "-c", "import sys; print(*sys.version_info[:2])"],
                         capture_output=True, text=True, check=True).stdout.split()
    return tuple(map(int, out))


def cross_runtime_interpreters():
    """One interpreter before and one from 3.12 (the built-in sum() change), or None.

    With PHASE2_CROSS_RUNTIME_PYTHONS set (CI), the listed interpreters are
    required; otherwise the repository runtimes and PATH are searched.
    """
    required = os.environ.get(CROSS_RUNTIME_ENV, "").split()
    names = required or [sys.executable, str(REPO / ".venv/bin/python"), str(REPO / ".venv-stage1/bin/python"),
                         "python3.10", "python3.11", "python3.12"]
    found = {}
    for name in names:
        executable = shutil.which(name)
        if executable is None:
            if required:
                raise AssertionError(f"{CROSS_RUNTIME_ENV}: {name} not found")
            continue
        found.setdefault(interpreter_version(executable), executable)
    old = [v for v in found if v < (3, 12)]
    new = [v for v in found if v >= (3, 12)]
    if not (old and new):
        if required:
            raise AssertionError(f"{CROSS_RUNTIME_ENV} must name a Python < 3.12 and one >= 3.12: {sorted(found)}")
        return None
    return [found[min(old)], found[max(new)]]


class CrossRuntimeComparisonTest(unittest.TestCase):
    """Real interpreter boundary: generate under one runtime, recompute under the other.

    Protocol §14 generates the comparison under the application runtime and runs
    the final pairing gate under the evaluation runtime; both must produce the
    same canonical bytes from the same method results.
    """

    def setUp(self):
        self.interpreters = cross_runtime_interpreters()
        if self.interpreters is None:
            self.skipTest("needs a Python < 3.12 and a Python >= 3.12 "
                          f"(set {CROSS_RUNTIME_ENV} to require them)")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.pair = Pair(Path(tmp.name))
        # Eight answerable items sharing every slice; the fourth has its evidence at
        # dense rank 3, reproducing DRIFT_RECIPROCAL_RANKS. q-5 stays unanswerable.
        items = [dict(id=f"q-{n:02d}", query=f"new revision camp day {n}", question_type="ACADEMIC_SCHEDULE",
                      evidence_groups=[{"items": [evidence("cal-new")]}]) for n in range(1, 9)]
        self.pair.put(runner.GOLDEN, jsonl(items + [item for item in GOLDEN if not item["evidence_groups"]]))
        self.pair.items = items
        top = ["cal-new", "cal-old", "guide", "fee"]
        self.pair.dense_rankings = {i["id"]: list(top) for i in items}
        self.pair.dense_rankings["q-04"] = ["cal-old", "guide", "cal-new", "fee"]
        self.pair.hybrid_rankings = copy.deepcopy(self.pair.dense_rankings)
        self.pair.hybrid_rankings["q-01"] = ["cal-old", "cal-new", "guide", "fee"]
        self.pair.build()

    def child(self, executable, mode, *paths):
        return subprocess.run([executable, "-I", "-c", CHILD, str(REPO), str(self.pair.root), mode,
                               *map(str, paths)], capture_output=True, check=True).stdout

    def test_same_comparison_bytes_on_both_sides_of_the_sum_change(self):
        stored = self.pair.comparison.read_bytes()
        mean = json.loads(stored)["slices"]["question_type:ACADEMIC_SCHEDULE"]["means"]["reciprocal_rank"]["dense"]
        self.assertEqual(mean, DRIFT_MEAN, "fixture no longer exercises the last-bit drift")
        outputs = {exe: self.child(exe, "compare", self.pair.dense, self.pair.hybrid) for exe in self.interpreters}
        for exe, data in outputs.items():
            with self.subTest(interpreter=exe):
                self.assertEqual(data, stored)
                result = json.loads(data)
                self.assertEqual(result["comparison_sha256"], json.loads(stored)["comparison_sha256"])
        for exe in self.interpreters:
            with self.subTest(verify=exe):
                self.child(exe, "verify", self.pair.comparison)
        self.assertEqual(self.pair.pair_errors(), [])


# ------------------------------------------------ failed-series quarantine

FAILED = REPO / integrity.FAILED_RUNS_DIR / "3550cbfa"
FAILED_REVISION = "3550cbfa293b616e5940665cf55c15b61127864c"
FAILED_SERIES = "phase2-hybrid-series-001"
FAILED_DENSE, FAILED_HYBRID = "p2-dense-kanana-c0-3550cbfa.json", "p2-hybrid-kanana-c0-3550cbfa.json"
FAILED_COMPARISON = "p2-comparison-3550cbfa.json"
FAILED_MANIFESTS = ("run-p2-dense-kanana-c0-3550cbfa.yaml", "run-p2-hybrid-kanana-c0-3550cbfa.yaml")
# Tracked inputs the 3550cbfa results and manifests name (read-only copies).
FAILED_INPUTS = ("docs/evaluation/phase2-hybrid-benchmark-protocol.md", "evaluation/datasets/golden-v1.jsonl",
                 "evaluation/corpus/pilot-v0.1/manifest.jsonl", "evaluation/corpus/pilot-v0.1/corpus-scope.yaml",
                 "uv.lock")
REJECTED = "was previously rejected by a failed canonical series"


def historical_failed_series_blob(_root, revision, path):
    """Resolve real preserved-run provenance; unlike synthetic seams, never read the temp tree."""
    return rm._read_git_blob(REPO, revision, path)


class FailedSeriesQuarantineTest(unittest.TestCase):
    """The rejected 3550cbfa series verifies as artifacts but is never admitted again.

    Reproduces the reviewed path: its results and manifests are put back at their
    original paths in a temporary root and a comparison is recomputed with the
    current code. Only copies are used; the preserved bytes are never written.
    """

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for relative in FAILED_INPUTS:
            (self.root / relative).parent.mkdir(parents=True, exist_ok=True)
            if relative == "uv.lock":
                (self.root / relative).write_bytes(
                    historical_failed_series_blob(self.root, FAILED_REVISION, relative)
                )
            else:
                shutil.copyfile(REPO / relative, self.root / relative)
        self.results, self.manifests = self.root / "evaluation/results", self.root / "evaluation/manifests"
        for directory, names in ((self.results, (FAILED_DENSE, FAILED_HYBRID)), (self.manifests, FAILED_MANIFESTS)):
            directory.mkdir(parents=True)
            for name in names:
                shutil.copyfile(FAILED / name, directory / name)
        self.comparison = self.results / FAILED_COMPARISON

    def quarantine(self):
        shutil.copytree(FAILED, self.root / integrity.FAILED_RUNS_DIR / "3550cbfa")

    def recompute(self):
        return cmp.compare(self.results / FAILED_DENSE, self.results / FAILED_HYBRID, self.root)

    def pair_errors(self, **kwargs):
        return pv.validate_pair(*(self.manifests / name for name in FAILED_MANIFESTS), self.comparison,
                                root=self.root,
                                git_blob_reader=historical_failed_series_blob, **kwargs)

    def assertQuarantined(self, errors):
        for side in ("dense manifest", "hybrid manifest"):
            self.assertTrue(any(e.startswith(f"quarantine: {side}:") and REJECTED in e for e in errors), errors)

    def test_repository_tombstone_rejects_the_series(self):
        tombstone = integrity.load_tombstone(FAILED, REPO)
        self.assertEqual((tombstone["canonical_status"], tombstone["canonical_decision"], tombstone["rerun_required"]),
                         ("REJECTED", None, "FULL"))
        self.assertIn((FAILED_REVISION, FAILED_SERIES), integrity.rejected_series(REPO))

    # D. integrity verification of the preserved artifacts still passes
    def test_preserved_artifacts_still_verify(self):
        for name in (FAILED_DENSE, FAILED_HYBRID):
            self.assertEqual(integrity.verify_run((FAILED / name).read_bytes())["run_class"], "CANONICAL")
        self.assertEqual(integrity.verify_comparison_seal((FAILED / FAILED_COMPARISON).read_bytes())["source_revision"],
                         FAILED_REVISION)
        self.quarantine()
        self.assertEqual(self.recompute()["source_revision"], FAILED_REVISION)  # compare() is integrity only

    # A. old Dense + Hybrid at their original paths -> new canonical comparison
    def test_restored_results_get_no_new_canonical_comparison(self):
        self.quarantine()
        result = self.recompute()
        with self.assertRaisesRegex(integrity.IntegrityError, REJECTED):
            cmp.admit(result, self.root, head=FAILED_REVISION)  # even at the series' own HEAD
        shutil.rmtree(self.root / integrity.FAILED_RUNS_DIR)
        with self.assertRaisesRegex(integrity.IntegrityError, "bound to the current revision"):
            cmp.admit(result, self.root, head="f" * 40)  # and at any other HEAD

    def test_comparison_cli_refuses_the_series(self):
        # The CLI recomputes the restored pair and must stop at admission, which it
        # checks against the repository's own tombstone and HEAD.
        output = self.root / "never-written.json"
        stderr = io.StringIO()
        with mock.patch.object(cmp, "compare", return_value=self.recompute()), contextlib.redirect_stderr(stderr):
            code = cmp.main(["--dense", str(self.results / FAILED_DENSE), "--hybrid",
                             str(self.results / FAILED_HYBRID), "--output", str(output)])
        self.assertEqual(code, 1)
        self.assertIn(REJECTED, stderr.getvalue())
        self.assertFalse(output.exists())

    def test_manifest_emitter_refuses_the_series(self):
        self.quarantine()
        with mock.patch.object(pm, "ROOT", self.root):
            with self.assertRaisesRegex(integrity.IntegrityError, REJECTED):
                pm.publish(self.results / FAILED_DENSE)
        self.assertEqual(sorted(p.name for p in self.manifests.iterdir()), sorted(FAILED_MANIFESTS))

    # B. the old comparison as it was
    def test_old_comparison_is_not_admitted(self):
        shutil.copyfile(FAILED / FAILED_COMPARISON, self.comparison)
        self.quarantine()
        errors = self.pair_errors()
        self.assertQuarantined(errors)
        self.assertTrue(any(e.startswith("quarantine: comparison:") for e in errors), errors)

    # C. old manifests + a comparison recomputed by the current code
    def test_old_manifests_with_a_new_comparison_are_not_admitted(self):
        self.comparison.write_bytes(integrity.canonical_bytes(self.recompute()))
        self.assertEqual(self.pair_errors(), [], "without the tombstone this pair would be admitted")
        self.quarantine()
        self.assertQuarantined(self.pair_errors())

    # The reviewed bypass: preserved bytes intact, only the tombstone's series
    # changed, old results and manifests restored, comparison regenerated.
    def test_tombstone_series_mutation_does_not_release_the_series(self):
        self.quarantine()
        directory = self.root / integrity.FAILED_RUNS_DIR / "3550cbfa"
        edit_tombstone(directory, lambda t: t.update(benchmark_series_id="phase2-hybrid-series-other"))
        for name, digest in json.loads((directory / integrity.TOMBSTONE).read_bytes())["preserved_artifacts"].items():
            self.assertEqual(integrity.sha256_bytes((directory / name).read_bytes()), digest)  # bytes untouched
        self.comparison.write_bytes(integrity.canonical_bytes(self.recompute()))
        errors = self.pair_errors()
        self.assertEqual(len(errors), 1, errors)
        self.assertIn("quarantine:", errors[0])
        self.assertIn(INVALID_TOMBSTONE, errors[0])
        self.assertIn(IDENTITY_MISMATCH, errors[0])
        with self.assertRaisesRegex(integrity.IntegrityError, INVALID_TOMBSTONE):
            cmp.admit(self.recompute(), self.root, head=FAILED_REVISION)

    def test_repository_tombstone_is_bound_to_its_artifacts(self):
        # Every identity the tombstone declares is read back from the preserved files.
        tombstone = integrity.load_tombstone(FAILED, REPO)
        self.assertEqual(sorted(tombstone["preserved_artifacts"]),
                         sorted((FAILED_DENSE, FAILED_HYBRID, FAILED_COMPARISON, *FAILED_MANIFESTS)))
        for method, name in (("DENSE", FAILED_DENSE), ("HYBRID", FAILED_HYBRID)):
            artifact = integrity.verify_run((FAILED / name).read_bytes())
            self.assertEqual((artifact["method"], artifact["run_id"], artifact["provenance"]["source_revision"],
                              artifact["computation"]["benchmark_series_id"], artifact["execution"]["series_id"]),
                             (method, tombstone["runs"][method]["run_id"], FAILED_REVISION, FAILED_SERIES,
                              FAILED_SERIES))
        for name in FAILED_MANIFESTS:
            manifest = rm.load(FAILED / name)
            self.assertEqual((manifest["benchmark_series_id"], manifest["environment"]["source_revision"]),
                             (FAILED_SERIES, FAILED_REVISION))

    def test_expected_revision_binds_the_final_gate(self):
        self.comparison.write_bytes(integrity.canonical_bytes(self.recompute()))
        errors = self.pair_errors(expected_revision="f" * 40)
        self.assertEqual(len([e for e in errors if e.startswith("admission:")]), 3, errors)


def write_tombstone(root, revision, series="series-x", **overrides):
    """Quarantine a real synthetic series: its five sealed files plus a valid tombstone.

    The series (Dense + Hybrid result, comparison, two manifests) is built by
    `Pair` at `revision` / `series` in a scratch root and copied byte-for-byte,
    so the tombstone's identity is the one its artifacts carry. `overrides` are
    then applied to the tombstone (None deletes a key).
    """
    directory = Path(root) / integrity.FAILED_RUNS_DIR / revision[:8]
    directory.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as scratch:
        pair = Pair(Path(scratch), revision=revision, series=series).build()
        for path in (pair.dense, pair.hybrid, pair.comparison, *pair.manifests.values()):
            shutil.copyfile(path, directory / path.name)
    runs = {m: {"run_id": f"p2-{m.lower()}-kanana-c0-{revision[:8]}",
                "result": f"p2-{m.lower()}-kanana-c0-{revision[:8]}.json"} for m in integrity.METHODS}
    tombstone = {
        "schema_version": integrity.TOMBSTONE_SCHEMA, "kind": integrity.TOMBSTONE_KIND,
        "source_revision": revision, "benchmark_series_id": series, "runs": runs,
        "failure": {"stage": "FINAL_PAIRING", "gate": "fixture", "reason": "fixture"},
        "canonical_status": "REJECTED", "canonical_decision": None, "rerun_required": "FULL",
        "preserved_artifacts": {p.name: integrity.sha256_bytes(p.read_bytes()) for p in sorted(directory.iterdir())},
    }
    for key, value in overrides.items():
        if value is None:
            tombstone.pop(key)
        else:
            tombstone[key] = value
    (directory / integrity.TOMBSTONE).write_bytes(integrity.canonical_bytes(tombstone))
    return directory


def edit_tombstone(directory, mutate):
    path = Path(directory) / integrity.TOMBSTONE
    tombstone = json.loads(path.read_bytes())
    mutate(tombstone)
    path.write_bytes(integrity.canonical_bytes(tombstone))


def replace_preserved(directory, name, data, new_name=None):
    """Swap a preserved file's bytes and record its new hash, so only identity can catch it."""
    directory = Path(directory)
    (directory / name).unlink()
    target = new_name or name
    (directory / target).write_bytes(data)

    def mutate(tombstone):
        preserved = tombstone["preserved_artifacts"]
        preserved.pop(name)
        preserved[target] = integrity.sha256_bytes(data)
    edit_tombstone(directory, mutate)


class CanonicalAdmissionTest(unittest.TestCase):
    """E / F on the synthetic pair: a new revision is admitted; a broken tombstone stops admission."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.pair = Pair(Path(tmp.name)).build()
        self.result = json.loads(self.pair.comparison.read_bytes())

    # E. a new, non-quarantined revision
    def test_new_revision_is_admitted(self):
        write_tombstone(self.pair.root, "d" * 40)  # an unrelated failed series
        self.assertEqual(self.pair.pair_errors(), [])
        cmp.admit(self.result, self.pair.root, head=REVISION)

    def test_another_series_at_the_same_revision_is_admitted(self):
        write_tombstone(self.pair.root, REVISION, series="another-series")
        self.assertEqual(self.pair.pair_errors(), [])
        cmp.admit(self.result, self.pair.root, head=REVISION)

    def test_head_binding_applies_to_canonical_only(self):
        with self.assertRaisesRegex(integrity.IntegrityError, "bound to the current revision"):
            cmp.admit(self.result, self.pair.root, head="d" * 40)
        cmp.admit(dict(self.result, run_class="DIAGNOSTIC"), self.pair.root, head="d" * 40)

    def test_tombstone_of_this_series_rejects_it(self):
        write_tombstone(self.pair.root, REVISION, series=runner.SERIES_ID)
        self.assertTrue(any(REJECTED in e for e in self.pair.pair_errors()))
        with self.assertRaisesRegex(integrity.IntegrityError, REJECTED):
            cmp.admit(self.result, self.pair.root, head=REVISION)

    # F. malformed tombstones fail closed, whatever revision they name
    def test_malformed_tombstone_fails_closed(self):
        revision = "d" * 40
        cases = {
            "missing field": dict(failure=None),
            "unknown field": dict(note="x"),
            "short revision": dict(source_revision="d" * 8),
            "accepted status": dict(canonical_status="ACCEPTED"),
            "recorded decision": dict(canonical_decision="DENSE PREFERRED"),
            "partial rerun": dict(rerun_required="PARTIAL"),
            "run id": dict(runs={m: {"run_id": "x", "result": f"p2-{m.lower()}-kanana-c0-dddddddd.json"}
                                 for m in integrity.METHODS}),
            "artifact hash": dict(preserved_artifacts={"p2-dense-kanana-c0-dddddddd.json": "0" * 64}),
        }
        for name, overrides in cases.items():
            with self.subTest(case=name):
                with tempfile.TemporaryDirectory() as tmp:
                    write_tombstone(tmp, revision, **overrides)
                    with self.assertRaises(integrity.IntegrityError):
                        integrity.rejected_series(Path(tmp))

    def test_tampered_tombstone_directory_fails_closed(self):
        dense = "p2-dense-kanana-c0-dddddddd.json"

        def expect_failure(mutate):
            with tempfile.TemporaryDirectory() as tmp:
                directory = write_tombstone(tmp, "d" * 40)
                mutate(directory)
                with self.assertRaises(integrity.IntegrityError):
                    integrity.rejected_series(Path(tmp))

        expect_failure(lambda d: (d / dense).write_bytes(b"[]\n"))  # preserved bytes changed
        expect_failure(lambda d: (d / integrity.TOMBSTONE).unlink())  # tombstone removed
        expect_failure(lambda d: (d / "extra.json").write_bytes(b"{}\n"))  # unrecorded artifact
        expect_failure(lambda d: d.rename(d.with_name("eeeeeeee")))  # directory renamed
        expect_failure(lambda d: (d / integrity.TOMBSTONE).write_text(
            json.dumps(json.loads((d / integrity.TOMBSTONE).read_text()))))  # non-canonical bytes
        expect_failure(lambda d: (d.parent / "notes.txt").write_text("x"))  # stray file

    def test_malformed_tombstone_stops_the_final_gate(self):
        write_tombstone(self.pair.root, "d" * 40, canonical_status="ACCEPTED")
        errors = self.pair.pair_errors()
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("quarantine:"), errors)
        with self.assertRaises(integrity.IntegrityError):
            cmp.admit(self.result, self.pair.root, head=REVISION)

    def test_git_head(self):
        head = subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"], capture_output=True, text=True)
        if head.returncode != 0:
            self.skipTest("not a Git checkout")
        self.assertEqual(integrity.git_head(REPO), head.stdout.strip())
        with self.assertRaisesRegex(integrity.IntegrityError, "cannot read the Git HEAD"):
            integrity.git_head(self.pair.root)


INVALID_TOMBSTONE = "invalid failed-series tombstone"
IDENTITY_MISMATCH = "artifact identity does not match tombstone"


class TombstoneIdentityBindingTest(unittest.TestCase):
    """The quarantine key is the identity the preserved artifacts carry, not the tombstone's word.

    Each case starts from a valid tombstone over a real synthetic series and
    changes one thing. Where a preserved file changes, its recorded hash is
    updated too, so only the identity cross-check can refuse it.
    """

    REV8 = REVISION[:8]
    DENSE, HYBRID = f"p2-dense-kanana-c0-{REV8}.json", f"p2-hybrid-kanana-c0-{REV8}.json"
    COMPARISON = f"p2-comparison-{REV8}.json"
    DENSE_MANIFEST, HYBRID_MANIFEST = f"run-p2-dense-kanana-c0-{REV8}.yaml", f"run-p2-hybrid-kanana-c0-{REV8}.yaml"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.directory = write_tombstone(self.root, REVISION, series=runner.SERIES_ID)

    def assertRejected(self, *fragments):
        with self.assertRaises(integrity.IntegrityError) as caught:
            integrity.rejected_series(self.root)
        for fragment in (INVALID_TOMBSTONE, *fragments):
            self.assertIn(fragment, str(caught.exception))
        return str(caught.exception)

    def rewrite_preserved(self, name, mutate, seal=None):
        value = json.loads((self.directory / name).read_bytes())
        mutate(value)
        replace_preserved(self.directory, name, integrity.canonical_bytes(seal(value) if seal else value))

    def rewrite_manifest(self, name, mutate):
        value = yaml.safe_load((self.directory / name).read_text(encoding="utf-8"))
        mutate(value)
        replace_preserved(self.directory, name,
                          yaml.safe_dump(value, sort_keys=False, allow_unicode=True).encode("utf-8"))

    def test_authentic_synthetic_series_is_quarantined(self):
        self.assertEqual(list(integrity.rejected_series(self.root)), [(REVISION, runner.SERIES_ID)])

    # A
    def test_tombstone_series_changed(self):
        edit_tombstone(self.directory, lambda t: t.update(benchmark_series_id="phase2-hybrid-series-other"))
        self.assertRejected(IDENTITY_MISMATCH, "benchmark_series_id")

    # B: same 8-character prefix, so only the full SHA comparison can tell
    def test_tombstone_source_revision_changed(self):
        edit_tombstone(self.directory, lambda t: t.update(source_revision=self.REV8 + "d" * 32))
        self.assertRejected(IDENTITY_MISMATCH, "source_revision")

    # C / D
    def test_tombstone_run_id_changed(self):
        for method in integrity.METHODS:
            with self.subTest(method=method):
                self.setUp()
                edit_tombstone(self.directory, lambda t: t["runs"][method].update(run_id=f"p2-{method.lower()}-x"))
                with self.assertRaises(integrity.IntegrityError):
                    integrity.rejected_series(self.root)

    # E: every preserved hash still matches; only the tombstone's identity moved
    def test_tombstone_identity_changed_with_hashes_intact(self):
        edit_tombstone(self.directory, lambda t: t.update(source_revision=self.REV8 + "e" * 32,
                                                          benchmark_series_id="phase2-hybrid-series-other"))
        self.assertRejected(IDENTITY_MISMATCH)

    # F
    def test_comparison_dense_input_run_id_changed(self):
        self.rewrite_preserved(self.COMPARISON, lambda c: c["inputs"]["dense"].update(run_id="p2-dense-other"),
                               seal=integrity.seal_comparison)
        self.assertRejected(IDENTITY_MISMATCH, "inputs are not the preserved Dense and Hybrid runs")

    def test_comparison_series_changed(self):
        self.rewrite_preserved(self.COMPARISON,
                               lambda c: c["config_identity"].update(benchmark_series_id="phase2-hybrid-series-other"),
                               seal=integrity.seal_comparison)
        self.assertRejected(IDENTITY_MISMATCH, "benchmark_series_id")

    # G
    def test_manifest_series_changed(self):
        for name in (self.DENSE_MANIFEST, self.HYBRID_MANIFEST):
            with self.subTest(manifest=name):
                self.setUp()
                self.rewrite_manifest(name, lambda m: m.update(benchmark_series_id="phase2-hybrid-series-other"))
                self.assertRejected(IDENTITY_MISMATCH, "benchmark_series_id")

    def test_manifest_source_revision_changed(self):
        self.rewrite_manifest(self.DENSE_MANIFEST,
                              lambda m: m["environment"].update(source_revision=self.REV8 + "d" * 32))
        self.assertRejected(IDENTITY_MISMATCH, "source_revision")

    # H
    def test_manifest_result_identity_changed(self):
        for field, value in (("result_sha256", "0" * 64), ("result_path", f"evaluation/results/{self.HYBRID}")):
            with self.subTest(field=field):
                self.setUp()
                self.rewrite_manifest(self.DENSE_MANIFEST, lambda m: m["artifacts"].update({field: value}))
                self.assertRejected(IDENTITY_MISMATCH, "does not point at the preserved DENSE result")

    # I
    def test_preserved_file_missing(self):
        (self.directory / self.COMPARISON).unlink()
        edit_tombstone(self.directory, lambda t: t["preserved_artifacts"].pop(self.COMPARISON))
        self.assertRejected("preserved_artifacts must be exactly")

    def test_preserved_file_added(self):
        replace_preserved(self.directory, self.COMPARISON, (self.directory / self.COMPARISON).read_bytes())
        (self.directory / "p2-comparison-extra.json").write_bytes(b"{}\n")
        edit_tombstone(self.directory, lambda t: t["preserved_artifacts"].update(
            {"p2-comparison-extra.json": integrity.sha256_bytes(b"{}\n")}))
        self.assertRejected("preserved_artifacts must be exactly")

    # J: right file names, wrong contents for the role
    def test_artifact_in_the_wrong_role(self):
        swaps = {
            "hybrid result as dense": (self.DENSE, self.HYBRID, "DENSE result"),
            "comparison as hybrid result": (self.HYBRID, self.COMPARISON, "schema_version"),
            "dense manifest as hybrid manifest": (self.HYBRID_MANIFEST, self.DENSE_MANIFEST, "HYBRID manifest"),
            "result as manifest": (self.DENSE_MANIFEST, self.DENSE, "manifest"),
        }
        for case, (slot, source, fragment) in swaps.items():
            with self.subTest(case=case):
                self.setUp()
                replace_preserved(self.directory, slot, (self.directory / source).read_bytes())
                self.assertRejected(fragment)

    def test_resealed_result_with_another_series(self):
        # A run re-sealed under another series no longer matches the tombstone,
        # the Hybrid predecessor or the comparison inputs.
        self.rewrite_preserved(self.DENSE, lambda r: (r["computation"].update(benchmark_series_id="other"),
                                                      r["execution"].update(series_id="other")),
                               seal=integrity.seal_run)
        self.assertRejected(IDENTITY_MISMATCH)

    def test_missing_identity_field_fails_closed(self):
        self.rewrite_manifest(self.HYBRID_MANIFEST, lambda m: m.pop("environment"))
        self.assertRejected("lacks identity field")

    def test_invalid_tombstone_stops_every_admission_point(self):
        pair = Pair(self.root).build()
        edit_tombstone(self.directory, lambda t: t.update(benchmark_series_id="phase2-hybrid-series-other"))
        errors = pair.pair_errors()
        self.assertEqual(len(errors), 1, errors)
        self.assertTrue(errors[0].startswith("quarantine:") and INVALID_TOMBSTONE in errors[0], errors)
        with self.assertRaisesRegex(integrity.IntegrityError, INVALID_TOMBSTONE):
            cmp.admit(json.loads(pair.comparison.read_bytes()), self.root, head=REVISION)
        with mock.patch.object(pm, "ROOT", self.root):
            with self.assertRaisesRegex(integrity.IntegrityError, INVALID_TOMBSTONE):
                pm.publish(pair.dense)


if __name__ == "__main__":
    unittest.main()
