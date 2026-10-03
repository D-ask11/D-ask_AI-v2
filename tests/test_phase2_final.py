"""Phase 2 final retrieval benchmark tooling: result → comparison → manifests → triple gate (M4-7).

Self-contained: a synthetic canonical DENSE / HYBRID / HYBRID_RERANK triple is built in a
temporary repository root from a small synthetic Golden set, corpus package, protocol
document and dependency lock. Nothing is read from the real Golden, corpus, raw sources or
Phase 1 results, so these tests run on a bare checkout, and no model is loaded and no
benchmark is run. Rankings, scores, texts and latency numbers are fixtures, not benchmark
results; the protocol's frozen values that depend on real files (Golden / corpus hashes, the
candidate config hash) are patched to the fixture's. Each mutation test changes one thing
and checks that the chain refuses it.

`CommittedArtifactTest` is the one class that reads the real repository: it checks the
frozen values against the committed M4-4 canonical artifacts and that the M4-4 tooling is
byte-unchanged.
"""
import copy
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

try:
    import yaml

    from scripts import phase2_final_comparison as cmp
    from scripts import phase2_final_integrity as integrity
    from scripts import phase2_final_manifest as pm
    from scripts import phase2_final_validate as pv
    from scripts import phase2_runner as runner
    from scripts import run_manifest as rm
    from scripts import stage2_metrics as metrics
    from tests.test_phase2_integrity import (
        CANDIDATE_CONFIG,
        EVALUABLE,
        GOLDEN,
        cross_runtime_interpreters,
        evidence,
        jsonl,
        rewrite,
    )
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc

REPO = Path(__file__).resolve().parents[1]
REVISION = "d" * 40
OTHER_REVISION = "e" * 40
DENSE, HYBRID, RERANK = integrity.METHODS
REAL_FROZEN_INPUTS = integrity.FROZEN_INPUTS  # before any fixture patches it
RERANK_PASSAGE = "passage text of {}"

# Synthetic corpus of seven documents (K_max = 7 documents per ranking).
DOCUMENTS = (
    dict(document_id="cal-old", topic_slug="calendar", supersedes=None,
         text="calendar old revision: camp on day 24"),
    dict(document_id="cal-new", topic_slug="calendar", supersedes="cal-old",
         text="calendar new revision: camp on day 23"),
    dict(document_id="guide", topic_slug="guide", supersedes=None, text="admission guide: submit documents online"),
    dict(document_id="fee", topic_slug="fee", supersedes=None, text="fee notice: one course costs 10"),
    dict(document_id="f-1", topic_slug="filler-1", supersedes=None, text="filler one"),
    dict(document_id="f-2", topic_slug="filler-2", supersedes=None, text="filler two"),
    dict(document_id="f-3", topic_slug="filler-3", supersedes=None, text="filler three"),
)
TEXTS = {d["document_id"]: d["text"] for d in DOCUMENTS}
FILLERS = ["f-1", "f-2", "f-3"]
DENSE_RANKINGS = {
    "q-1": ["cal-new", "cal-old", "guide", "fee"] + FILLERS,
    "q-2": ["guide", "fee", "cal-new", "cal-old"] + FILLERS,
    "q-3": ["cal-new", "guide", "cal-old", "fee"] + FILLERS,
    "q-4": ["cal-old", "cal-new", "guide", "fee"] + FILLERS,
}
SPARSE_LEG = ["guide", "fee"]
LATENCY_MS = {DENSE: 15.0, HYBRID: 16.0, RERANK: 40.0}
GUARD_PROFILE = {"gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]], "device": "cuda"}
EMPTY_DIFF = hashlib.sha256(b"").hexdigest()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def latency_block(method, items):
    """Raw samples that satisfy the frozen layout, and the summaries recomputed from them."""
    expected = integrity.WARM_BOUNDARIES[method]
    samples = []
    for p in range(integrity.MEASURED_PASSES):
        for index, item in enumerate(items):
            for b_index, (boundary, ks) in enumerate(expected.items()):
                base = LATENCY_MS[method] if boundary == "retrieval" else 1.0 + b_index
                for k in ks:
                    ns = int(base * 1e6) + p * 1000 + index * 10 + (k or 0)
                    samples.append({"pass": p, "item_id": item, "boundary": boundary, "k": k, "ns": ns})
    warm = {boundary: {("none" if k is None else str(k)): integrity.summarize_ms(
        [s["ns"] for s in samples if s["boundary"] == boundary and s["k"] == k]) for k in ks}
        for boundary, ks in expected.items()}
    return {"protocol": integrity.latency_protocol_record(),
            "phase_order": list(integrity.PHASE_ORDER[method]),
            "cold_ns": {key: 1000 for key in integrity.COLD_KEYS[method]},
            "warm": warm, "raw_samples": samples, "resources": {}}


class Triple:
    """Writes a sealed canonical triple, its comparison and manifests under `root`."""

    def __init__(self, root, revision=REVISION, protocol_text=None, golden=None, items=None, dense=None,
                 hybrid=None, run_class="CANONICAL", python=None):
        self.root = Path(root)
        self.run_class = run_class
        self.python = python or {}  # method -> interpreter version recorded in that run's environment
        self.revision = revision
        self.patches = []
        real = REAL_FROZEN_INPUTS
        self.put(integrity.PROTOCOL, protocol_text or "# Fixture final protocol\n\n```\nStatus: FROZEN (v1)\n```\n")
        self.put(real["golden"]["path"], jsonl(golden or GOLDEN))
        self.put(real["corpus"]["path"], jsonl({k: v for k, v in d.items() if k != "text"} for d in DOCUMENTS))
        self.put(f"{Path(real['corpus']['path']).parent.as_posix()}/corpus-scope.yaml",
                 f"corpus_version: {real['corpus']['version']}\n")
        for name in ("phase1_plan", "c0_payload", "phase1_reference"):
            self.put(real[name]["path"], f"fixture {name}\n")
        self.put("uv.lock", "fixture-lock==1\n")
        self.frozen_inputs = {name: {**value, "sha256": self.ref(value["path"])["sha256"]}
                              for name, value in real.items()}
        for target, value in (("FROZEN_INPUTS", self.frozen_inputs),
                              ("CANDIDATE_CONFIG_SHA256", integrity.compact_sha256(self.candidate()["config"]))):
            patcher = mock.patch.object(integrity, target, value)
            patcher.start()
            self.patches.append(patcher)
        self.items = copy.deepcopy(items or EVALUABLE)
        self.dense_rankings = copy.deepcopy(dense or DENSE_RANKINGS)
        self.hybrid_rankings = copy.deepcopy(hybrid or DENSE_RANKINGS)
        if hybrid is None:
            first = self.hybrid_rankings["q-1"]
            first[0], first[1] = first[1], first[0]  # HYBRID loses Sufficiency@1 on q-1
        # Rerank scores aligned with the fused (HYBRID) order; q-1's correct document is lifted back.
        self.rerank_scores = {item: [5.0 - i for i in range(7)] for item in self.hybrid_rankings}
        if "q-1" in self.rerank_scores and hybrid is None:
            self.rerank_scores["q-1"] = [0.1, 0.9, -1.0, -2.0, -3.0, -4.0, -5.0]
        self.passage_text = lambda document: RERANK_PASSAGE.format(document)

    def close(self):
        for patcher in self.patches:
            patcher.stop()

    # -------------------------------------------------------------- files

    def put(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def ref(self, relative):
        return {"path": relative, "sha256": sha((self.root / relative).read_bytes())}

    def candidate(self):
        return {"candidate_id": CANDIDATE_CONFIG["candidate_id"], "provider": "local",
                "model": CANDIDATE_CONFIG["model"], "version": CANDIDATE_CONFIG["revision"],
                "config": CANDIDATE_CONFIG}

    # ------------------------------------------------------------ records

    def retrieval(self, method):
        record = {"method": method, "k_values": list(integrity.K_VALUES), "k_max": integrity.K_MAX,
                  "candidate_depth": None, "sparse": None, "fusion": None, "reranker": None}
        if method != DENSE:
            f = integrity.FROZEN_HYBRID
            record.update(
                candidate_depth=f["candidate_depth"],
                sparse={"scoring_id": f["scoring_id"], "tokenizer_id": f["tokenizer_id"],
                        "implementation": "fixture.bm25", "version": "git-blob:" + "1" * 40,
                        "config": {"k1": f["k1"], "b": f["b"]}},
                fusion={"fusion_id": f["fusion_id"], "implementation": "fixture.rrf",
                        "version": "git-blob:" + "2" * 40, "config": {"k": f["rrf_k"]}})
        if method == RERANK:
            record["reranker"] = {**copy.deepcopy(integrity.FROZEN_RERANKER), "version": "git-blob:" + "3" * 40}
        return record

    def rankings_for(self, method):
        """Final ranking rows per item for `method`: (document_id, chunk_id, score)."""
        if method == DENSE:
            return {i: [{"document_id": d, "chunk_id": "c", "score": 1.0 / r}
                        for r, d in enumerate(ranking, 1)] for i, ranking in self.dense_rankings.items()}
        fused = {i: [{"document_id": d, "chunk_id": "c", "score": 1.0 / (60 + r)}
                     for r, d in enumerate(ranking, 1)] for i, ranking in self.hybrid_rankings.items()}
        if method == HYBRID:
            return fused
        out = {}
        for item, rows in fused.items():
            scores = self.rerank_scores[item]
            order = sorted(range(len(rows)), key=lambda i: (-scores[i], i))
            out[item] = [{"document_id": rows[i]["document_id"], "chunk_id": "c", "score": scores[i]}
                         for i in order]
        return out

    def trace(self):
        fused = self.rankings_for(HYBRID)
        per_item = {}
        for item, rows in fused.items():
            scores = self.rerank_scores[item]
            order = sorted(range(len(rows)), key=lambda i: (-scores[i], i))
            rank_of = {index: rank for rank, index in enumerate(order, 1)}
            per_item[item] = [{
                "document_id": row["document_id"], "chunk_id": "c", "fused_rank": index + 1,
                "fused_score": row["score"], "rerank_score": scores[index], "rerank_rank": rank_of[index],
                "passage_sha256": sha(self.passage_text(row["document_id"]).encode())}
                for index, row in enumerate(rows)]
        return {"input_semantics": "query + representative passage", "per_item": per_item}

    def computation(self, method):
        rankings = self.rankings_for(method)
        documents = {k: [r["document_id"] for r in rows] for k, rows in rankings.items()}
        scores = metrics.evaluate(self.items, documents, parsed_texts=TEXTS, k_values=runner.K_VALUES)
        component = lambda cid: {"control_id": cid, "implementation": f"fixture.{cid}", "version": "1", "config": {}}
        ids = [item["id"] for item in self.items]
        legs = None
        if method != DENSE:
            legs = {i: {"dense": [{"document_id": d, "chunk_id": "c", "score": 0.5} for d in self.dense_rankings[i]],
                        "sparse": [{"document_id": d, "chunk_id": "c", "score": 1.0} for d in SPARSE_LEG]}
                    for i in ids}
        components = {"mode": method, "reranker": None}
        if method == RERANK:
            r = integrity.FROZEN_RERANKER
            components["reranker"] = {"class": r["implementation"], "model": r["model"], "revision": r["revision"],
                                      "device": "cuda", "dtype": "float16", "max_pair_tokens": 2048}
        return integrity.build_computation(
            protocol={**self.ref(integrity.PROTOCOL), "version": integrity.PROTOCOL_VERSION},
            inputs={**{name: dict(value) for name, value in self.frozen_inputs.items()},
                       "protocol": self.ref(integrity.PROTOCOL),
                       "p0_parse_report": {"path": "evaluation/parsed/pilot-v0.1/parse-report.json",
                                           "sha256": "9" * 64},
                       "metric_implementation": {"implementation": "scripts.stage2_metrics:evaluate",
                                                 "path": "scripts/stage2_metrics.py", "sha256": "8" * 64}},
            candidate=self.candidate(),
            candidate_guard={"config_sha256": integrity.compact_sha256(CANDIDATE_CONFIG), "exact_match": True},
            controls={"parser": component("P0"), "chunking": component("C0"), "search_store": component("S0")},
            retrieval=self.retrieval(method),
            code_constants=dict(integrity.FROZEN_HYBRID),
            components=components,
            chunks={"chunk_count": len(DOCUMENTS), "matches_frozen_c0_payload": True},
            evaluation={"evaluable_item_ids": ids, "evaluable_item_count": len(ids),
                        "excluded_items": [{"item_id": item["id"], "reason_code": "UNANSWERABLE",
                                            "blocking_document_ids": [], "detail": None}
                                           for item in GOLDEN if not item["evidence_groups"]],
                        "document_eligibility": [{"document_id": d["document_id"], "eligible": True,
                                                  "reason_code": None, "detail": None}
                                                 for d in sorted(DOCUMENTS, key=lambda d: d["document_id"])]},
            queries={i["id"]: {"sha256": sha(i["query"].encode())} for i in self.items},
            rankings=rankings,
            legs=legs,
            reranking=self.trace() if method == RERANK else None,
            phase1_fidelity={("final_ranking" if method == DENSE else "dense_leg"): {"all_match": True}},
            k_boundary_ties=[],
            metrics=runner.serialize_metrics(scores),
        )

    def environment(self):
        return {"os": "Linux-fixture", "architecture": "x86_64", "cpu": "cpu-fixture", "logical_cpus": 32,
                "memory_total_bytes": 134794547200, "python": "3.12.14", "dependency_lock": self.ref("uv.lock"),
                "packages": {"torch": "fixture"}, "torch_num_threads": 24, "torch_num_interop_threads": 24,
                "device": "cuda", "accelerator": "NVIDIA GeForce RTX 4090",
                "accelerator_detail": "NVIDIA GeForce RTX 4090, fixture", "pdftotext": "pdftotext fixture",
                "other_gpu_compute_processes_at_start": ""}

    def run_artifact(self, method, predecessor=None, revision=None):
        revision = revision or self.revision
        return integrity.build_run(
            method=method, run_class=self.run_class, computation=self.computation(method),
            execution={"series_id": integrity.SERIES_ID, "method_order": list(integrity.METHODS),
                       "position": integrity.METHODS.index(method) + 1, "predecessor": predecessor},
            environment_guard={"reference_profile": GUARD_PROFILE, "mismatches": [], "passed": True},
            latency=latency_block(method, [item["id"] for item in self.items]),
            orchestration={"implementation": "fixture"},
            environment={**self.environment(), **({"python": self.python[method]} if method in self.python else {})},
            provenance={"source_revision": revision, "working_tree_dirty": False,
                        "source_snapshot": {"head": revision, "tracked": {"paths": [], "diff_sha256": EMPTY_DIFF},
                                            "staged": {"paths": [], "diff_sha256": EMPTY_DIFF}, "untracked": []},
                        "source_snapshot_reverified_before_publish": True})

    def write(self, relative, artifact, seal=integrity.seal_run):
        data = integrity.canonical_bytes(seal(artifact) if seal else artifact)
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return path

    def identity(self, path):
        data = path.read_bytes()
        return integrity.run_identity(integrity.path_label(path, self.root), data, json.loads(data))

    def result_path(self, method):
        return self.root / "evaluation/results" / f"{integrity.run_id_for(method, self.revision)}.json"

    def build(self):
        results = "evaluation/results"
        self.results = {}
        predecessor = None
        for method in integrity.METHODS:
            name = f"{results}/{integrity.run_id_for(method, self.revision)}.json"
            self.results[method] = self.write(name, self.run_artifact(method, predecessor))
            predecessor = self.identity(self.results[method])
        self.comparison = self.write(f"{results}/{integrity.comparison_name(self.revision)}",
                                     cmp.compare(self.results, self.root), seal=None)
        self.emit_manifests()
        return self

    def emit_manifests(self):
        self.manifests = {}
        for method in integrity.METHODS:
            manifest, _ = pm.build(self.results[method], root=self.root, created_at="2026-01-01T00:00:00Z")
            path = self.root / "evaluation/manifests" / f"run-{manifest['run_id']}.yaml"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(yaml.safe_dump(manifest, sort_keys=False, allow_unicode=True), encoding="utf-8")
            self.manifests[method] = path

    def triple_errors(self, **kwargs):
        return pv.validate_triple(self.manifests[DENSE], self.manifests[HYBRID], self.manifests[RERANK],
                                  self.comparison, root=self.root,
                                  git_blob_reader=lambda root, _revision, path: (Path(root) / path).read_bytes(),
                                  **kwargs)

    def rebuild_comparison(self):
        self.comparison.unlink()
        self.comparison = self.write(f"evaluation/results/{integrity.comparison_name(self.revision)}",
                                     cmp.compare(self.results, self.root), seal=None)


class TripleCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.triple = Triple(Path(tmp.name))
        self.addCleanup(self.triple.close)
        self.triple.build()

    def reseal(self, method, mutate):
        rewrite(self.triple.results[method], mutate, seal=integrity.seal_run)

    def assertRejects(self, fragment, function, *args):
        with self.assertRaises(integrity.IntegrityError) as caught:
            function(*args)
        self.assertIn(fragment, str(caught.exception))

    def compare(self):
        return cmp.compare(self.triple.results, self.triple.root)

    def assertComparisonRefuses(self, fragment):
        self.assertRejects(fragment, cmp.compare, self.triple.results, self.triple.root)

    def assertTripleHasError(self, fragment, errors=None):
        errors = self.triple.triple_errors() if errors is None else errors
        self.assertTrue(any(fragment in e for e in errors), errors)


# --------------------------------------------------------------- the chain


class TripleChainTest(TripleCase):
    def test_valid_triple(self):
        self.assertEqual(self.triple.triple_errors(), [])
        stored = cmp.verify_comparison(self.triple.comparison, self.triple.root)
        self.assertEqual(stored["run_class"], "CANONICAL")
        self.assertEqual(stored["decision"]["decision"], "DENSE_BEST_MEASURED")

    def test_manifests_are_v03_and_only_the_rerank_run_records_a_reranker(self):
        for method in integrity.METHODS:
            manifest = rm.load(self.triple.manifests[method])
            self.assertEqual(manifest["schema_version"], "run-manifest-v0.3")
            self.assertEqual(manifest["stage"], "P2_FINAL_RETRIEVAL_COMPARISON")
            self.assertEqual(manifest["retrieval"]["method"], method)
            self.assertEqual(manifest["retrieval"]["reranker"] is not None, method == RERANK)

    def test_comparison_serialization_is_deterministic(self):
        first, second = integrity.canonical_bytes(self.compare()), integrity.canonical_bytes(self.compare())
        self.assertEqual(first, second)
        self.assertEqual(first, self.triple.comparison.read_bytes())
        # The slot, not the order the caller built the mapping in, names each run.
        shuffled = {m: self.triple.results[m] for m in (RERANK, DENSE, HYBRID)}
        self.assertEqual(integrity.canonical_bytes(cmp.compare(shuffled, self.triple.root)), first)

    def test_comparison_binds_the_input_hashes(self):
        stored = json.loads(self.triple.comparison.read_bytes())
        for method, key in cmp.KEYS.items():
            self.assertEqual(stored["inputs"][key]["sha256"], sha(self.triple.results[method].read_bytes()))
            self.assertEqual(stored["inputs"][key]["method"], method)
        rewrite(self.triple.results[RERANK], lambda v: v["latency"]["warm"]["retrieval"]["5"].update(p95_ms=1.0))
        self.assertComparisonRefuses("payload_sha256")

    def test_resealed_forged_comparison_is_rejected_by_recomputation(self):
        rewrite(self.triple.comparison,
                lambda v: v["aggregate"]["metrics"]["mrr"].update(hybrid_rerank=0.123), seal=integrity.seal_comparison)
        self.assertRejects("does not recompute", cmp.verify_comparison, self.triple.comparison, self.triple.root)
        self.assertTripleHasError("comparison")

    def test_changed_comparison_decision_is_rejected(self):
        rewrite(self.triple.comparison, lambda v: v["decision"].update(decision="HYBRID_RERANK_BEST_MEASURED"))
        self.assertRejects("comparison_sha256", cmp.verify_comparison, self.triple.comparison, self.triple.root)

    def test_explicit_method_identity(self):
        swapped = dict(self.triple.results)
        swapped[DENSE], swapped[HYBRID] = swapped[HYBRID], swapped[DENSE]
        self.assertRejects("slot holds a", cmp.compare, swapped, self.triple.root)

    def test_method_duplication_is_refused(self):
        duplicated = dict(self.triple.results)
        duplicated[RERANK] = duplicated[HYBRID]
        self.assertRejects("three distinct result files", cmp.compare, duplicated, self.triple.root)

    def test_missing_one_run_is_refused(self):
        partial = {m: p for m, p in self.triple.results.items() if m != RERANK}
        self.assertRejects("exactly one run per method", cmp.compare, partial, self.triple.root)
        errors = pv.validate_triple(self.triple.manifests[DENSE], self.triple.manifests[HYBRID],
                                    self.triple.root / "evaluation/manifests/run-missing.yaml",
                                    self.triple.comparison, root=self.triple.root)
        self.assertTripleHasError("RM1", errors)

    def test_wrong_result_sha_in_a_manifest(self):
        manifest = rm.load(self.triple.manifests[HYBRID])
        manifest["artifacts"]["result_sha256"] = "0" * 64
        self.triple.manifests[HYBRID].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        self.assertTripleHasError("SHA-256 mismatch")

    def test_changed_result_file_fails_manifest_validation_even_with_a_fresh_hash(self):
        rewrite(self.triple.results[HYBRID], lambda v: v["computation"]["metrics"].update(mrr=1.0))
        manifest = rm.load(self.triple.manifests[HYBRID])
        manifest["artifacts"]["result_sha256"] = sha(self.triple.results[HYBRID].read_bytes())
        self.triple.manifests[HYBRID].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        errors = rm.validate_manifest(
            self.triple.manifests[HYBRID], root=self.triple.root,
            git_blob_reader=lambda root, _revision, path: (Path(root) / path).read_bytes(),
        )
        self.assertTrue(any("P2 result integrity" in e for e in errors), errors)
        self.assertRejects("computation_sha256", pm.build, self.triple.results[HYBRID])

    def test_manifests_swapped_between_slots(self):
        errors = pv.validate_triple(self.triple.manifests[HYBRID], self.triple.manifests[DENSE],
                                    self.triple.manifests[RERANK], self.triple.comparison,
                                    root=self.triple.root,
                                    git_blob_reader=lambda root, _revision, path: (Path(root) / path).read_bytes())
        self.assertTripleHasError("is not the DENSE run", errors)

    def test_expected_revision_binds_the_gate(self):
        self.assertEqual(self.triple.triple_errors(expected_revision=REVISION), [])
        self.assertTripleHasError("is not the expected", self.triple.triple_errors(expected_revision=OTHER_REVISION))


class ControlMismatchTest(TripleCase):
    """A difference in anything but the method is refused, in the run itself or in the comparison."""

    def test_source_revision_mismatch(self):
        other = self.triple.run_artifact(HYBRID, self.triple.identity(self.triple.results[DENSE]),
                                         revision=OTHER_REVISION)
        path = self.triple.write("evaluation/other/" + integrity.run_id_for(HYBRID, OTHER_REVISION) + ".json", other)
        self.assertRejects("different source", cmp.compare, {**self.triple.results, HYBRID: path}, self.triple.root)

    def test_golden_mismatch(self):
        self.reseal(DENSE, lambda v: v["computation"]["inputs"]["golden"].update(sha256="0" * 64))
        self.assertComparisonRefuses("inputs.golden differs from the protocol")

    def test_corpus_mismatch(self):
        self.reseal(HYBRID, lambda v: v["computation"]["inputs"]["corpus"].update(sha256="0" * 64))
        self.assertComparisonRefuses("inputs.corpus differs from the protocol")

    def test_protocol_mismatch_in_the_run_and_in_a_manifest(self):
        self.reseal(RERANK, lambda v: v["computation"]["protocol"].update(path="docs/evaluation/other.md"))
        self.assertComparisonRefuses("computation.protocol")
        manifest = rm.load(self.triple.manifests[DENSE])
        manifest["inputs"]["benchmark_plan_sha256"] = "0" * 64
        self.triple.manifests[DENSE].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        self.assertTripleHasError("RM4")

    def test_a_draft_protocol_is_not_admitted(self):
        protocol = self.triple.root / integrity.PROTOCOL
        protocol.write_text("# x\n\n```\nStatus: DRAFT (v1)\n```\n", encoding="utf-8")
        self.assertRejects("FROZEN", integrity.require_frozen_protocol, self.triple.root)
        self.assertTripleHasError("FROZEN")

    def test_candidate_depth_mismatch(self):
        self.reseal(RERANK, lambda v: v["computation"]["retrieval"].update(candidate_depth=30))
        self.assertComparisonRefuses("candidate_depth differs from protocol")

    def test_candidate_depth_mismatch_between_manifests(self):
        manifest = rm.load(self.triple.manifests[RERANK])
        manifest["retrieval"]["candidate_depth"] = 30
        self.triple.manifests[RERANK].write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        errors = self.triple.triple_errors()
        self.assertTripleHasError("RM6", errors)
        self.assertTripleHasError("P2 final hybrid configuration", errors)

    def test_bm25_mismatch(self):
        self.reseal(HYBRID, lambda v: v["computation"]["retrieval"]["sparse"]["config"].update(k1=1.5))
        self.assertComparisonRefuses("BM25 record differs")

    def test_rrf_mismatch(self):
        def tune(v):
            v["computation"]["retrieval"]["fusion"].update(fusion_id="rrf-k=20", config={"k": 20})
        self.reseal(RERANK, tune)
        self.assertComparisonRefuses("RRF record differs")

    def test_hybrid_stages_differing_between_the_two_hybrid_runs_are_refused(self):
        def other_version(v):
            v["computation"]["retrieval"]["sparse"]["version"] = "git-blob:" + "7" * 40
        self.reseal(RERANK, other_version)
        self.assertComparisonRefuses("differ in candidate_depth/sparse/fusion")

    def test_embedding_candidate_mismatch(self):
        self.reseal(DENSE, lambda v: v["computation"]["candidate_guard"].update(config_sha256="0" * 64))
        self.assertComparisonRefuses("not the Phase 1 accepted configuration")

    def test_controls_mismatch(self):
        self.reseal(HYBRID, lambda v: v["computation"]["controls"]["chunking"].update(version="2"))
        self.assertComparisonRefuses("differ beyond the method: controls")

    def test_k_mismatch(self):
        self.reseal(DENSE, lambda v: v["computation"]["retrieval"].update(k_values=[1, 3, 7]))
        self.assertComparisonRefuses("K / K_max")

    def test_runtime_mismatch(self):
        self.reseal(RERANK, lambda v: v["environment"].update(python="3.12.15"))
        self.assertComparisonRefuses("different environments")

    def test_hardware_guard_failure(self):
        self.reseal(HYBRID, lambda v: v["environment_guard"].update(passed=False, mismatches=["GPU"]))
        self.assertComparisonRefuses("reference-environment and GPU guard")

    def test_dirty_source(self):
        self.reseal(HYBRID, lambda v: v["provenance"].update(working_tree_dirty=True))
        self.assertComparisonRefuses("clean source snapshot")
        self.reseal(HYBRID, lambda v: v["provenance"].update(working_tree_dirty=False))
        self.reseal(HYBRID, lambda v: v["provenance"]["source_snapshot"]["untracked"].append(["x", "y"]))
        self.assertComparisonRefuses("clean source snapshot")

    def test_snapshot_not_reverified(self):
        self.reseal(DENSE, lambda v: v["provenance"].update(source_snapshot_reverified_before_publish=False))
        self.assertComparisonRefuses("not re-verified")

    def test_diagnostic_and_canonical_runs_are_not_compared_and_get_no_manifest(self):
        self.reseal(HYBRID, lambda v: v.update(run_class="DIAGNOSTIC"))
        self.assertComparisonRefuses("canonical and diagnostic")
        with self.assertRaises(pm.ManifestBuildError):
            pm.publish(self.triple.results[HYBRID], root=self.triple.root)

    def test_phase1_fidelity_must_hold(self):
        self.reseal(DENSE, lambda v: v["computation"]["phase1_fidelity"]["final_ranking"].update(all_match=False))
        self.assertComparisonRefuses("does not equal the Phase 1 reference")


class ExecutionChainTest(TripleCase):
    def test_hybrid_must_name_dense_as_its_predecessor(self):
        self.reseal(HYBRID, lambda v: v["execution"].update(predecessor=None))
        self.assertComparisonRefuses("names its predecessor")

    def test_rerank_must_follow_hybrid_not_dense(self):
        dense_identity = self.triple.identity(self.triple.results[DENSE])
        self.reseal(RERANK, lambda v: v["execution"].update(predecessor=dense_identity))
        self.assertComparisonRefuses("predecessor is not this HYBRID result")

    def test_dense_cannot_have_a_predecessor(self):
        self.reseal(DENSE, lambda v: v["execution"].update(predecessor=self.triple.identity(self.triple.results[HYBRID])))
        self.assertComparisonRefuses("names its predecessor unless it is the first")

    def test_reversed_order(self):
        self.reseal(HYBRID, lambda v: v["execution"].update(position=1))
        self.assertComparisonRefuses("frozen order")

    def test_predecessor_bytes_changed_after_the_fact(self):
        self.reseal(DENSE, lambda v: v["latency"]["cold_ns"].update(model_load=7))
        self.assertComparisonRefuses("predecessor")


class RerankedRunTest(TripleCase):
    def test_reranker_record_missing(self):
        self.reseal(RERANK, lambda v: v["computation"]["retrieval"].update(reranker=None))
        self.assertComparisonRefuses("HYBRID_RERANK requires retrieval.reranker")

    def test_hybrid_and_dense_must_not_record_a_reranker(self):
        record = copy.deepcopy(self.triple.retrieval(RERANK)["reranker"])
        self.reseal(HYBRID, lambda v: v["computation"]["retrieval"].update(reranker=record))
        self.assertComparisonRefuses("HYBRID must record retrieval.reranker = null")
        self.reseal(HYBRID, lambda v: v["computation"]["retrieval"].update(reranker=None))
        self.reseal(DENSE, lambda v: v["computation"]["retrieval"].update(reranker=record))
        self.assertComparisonRefuses("DENSE must record retrieval.reranker = null")

    def test_reranker_identity_differs_from_the_protocol(self):
        cases = {"revision": "a" * 40, "model": "BAAI/bge-reranker-v2-gemma",
                 "implementation": "fixture.other:Reranker", "provider": "remote", "reranker_id": "other"}
        for field, value in cases.items():
            with self.subTest(field=field):
                self.reseal(RERANK, lambda v: v["computation"]["retrieval"]["reranker"].update({field: value}))
                self.assertComparisonRefuses(f"retrieval.reranker.{field} differs from the protocol")
                self.reseal(RERANK, lambda v: v["computation"]["retrieval"]["reranker"].update(
                    {field: integrity.FROZEN_RERANKER[field]}))

    def test_reranker_config_differs_from_the_protocol(self):
        cases = {"dtype": "float32", "device": "cpu", "max_pair_tokens": 512, "trust_remote_code": True,
                 "truncation": True, "score_semantics": "sigmoid", "input_semantics": "title+passage"}
        for key, value in cases.items():
            with self.subTest(key=key):
                self.reseal(RERANK, lambda v: v["computation"]["retrieval"]["reranker"]["config"].update({key: value}))
                self.assertComparisonRefuses(f"retrieval.reranker.config.{key} differs")
                self.reseal(RERANK, lambda v: v["computation"]["retrieval"]["reranker"]["config"].update(
                    {key: integrity.FROZEN_RERANKER["config"][key]}))

    def test_reranker_version_must_be_a_git_blob(self):
        self.reseal(RERANK, lambda v: v["computation"]["retrieval"]["reranker"].update(version="latest"))
        self.assertComparisonRefuses("git-blob identity")

    def test_ranking_must_be_the_rerank_order_of_the_recorded_scores(self):
        def swap(v):
            rows = v["computation"]["rankings"]["q-2"]
            rows[0], rows[1] = rows[1], rows[0]
        self.reseal(RERANK, swap)
        self.assertComparisonRefuses("not the rerank order")

    def test_an_exact_tie_keeps_the_fused_order(self):
        self.triple.rerank_scores["q-2"] = [1.0, 1.0, 1.0, 0.5, 0.5, 0.5, 0.5]
        self.reseal(RERANK, lambda v: v["computation"].update(
            rankings=self.triple.rankings_for(RERANK), reranking=self.triple.trace()))
        # The tie is broken by the fused order; recomputing the whole chain accepts it.
        self.assertEqual([r["document_id"] for r in self.compare()["per_query"][1]["rerank"]][:3],
                         ["guide", "fee", "cal-new"])
        self.assertEqual([r["rerank_rank"] for r in self.triple.trace()["per_item"]["q-2"]][:3], [1, 2, 3])

    def test_a_tie_broken_against_the_fused_order_is_rejected(self):
        self.triple.rerank_scores["q-2"] = [1.0, 1.0, 1.0, 0.5, 0.5, 0.5, 0.5]
        def swap(v):
            v["computation"]["reranking"] = self.triple.trace()
            rows = self.triple.rankings_for(RERANK)
            rows["q-2"][0], rows["q-2"][1] = rows["q-2"][1], rows["q-2"][0]
            v["computation"]["rankings"] = rows
        self.reseal(RERANK, swap)
        self.assertComparisonRefuses("not the rerank order")

    def test_reranked_candidates_must_be_the_hybrid_fused_ranking(self):
        def other_fused(v):
            v["computation"]["reranking"]["per_item"]["q-1"][0]["fused_score"] = 0.5
            order = v["computation"]["reranking"]["per_item"]["q-1"]
            v["computation"]["rankings"]["q-1"] = [
                {"document_id": r["document_id"], "chunk_id": r["chunk_id"], "score": r["rerank_score"]}
                for r in sorted(order, key=lambda r: r["rerank_rank"])]
        self.reseal(RERANK, other_fused)
        self.assertComparisonRefuses("not HYBRID's fused ranking")

    def test_dense_leg_of_a_hybrid_run_must_be_the_dense_ranking(self):
        def reorder(v):
            leg = v["computation"]["legs"]["q-3"]["dense"]
            leg[0], leg[1] = leg[1], leg[0]
        self.reseal(RERANK, reorder)
        self.assertComparisonRefuses("dense leg differs from the DENSE ranking")

    def test_a_raw_latency_sample_edit_is_caught_even_when_resealed(self):
        self.reseal(HYBRID, lambda v: v["latency"]["raw_samples"][0].update(ns=999))
        self.assertComparisonRefuses("does not recompute from the raw samples")

    def test_latency_layout_is_frozen(self):
        self.reseal(RERANK, lambda v: v["latency"]["protocol"].update(measured_passes=5))
        self.assertComparisonRefuses("latency passes")
        self.reseal(RERANK, lambda v: v["latency"]["protocol"].update(measured_passes=20))
        self.reseal(RERANK, lambda v: v["latency"].update(phase_order=list(reversed(v["latency"]["phase_order"]))))
        self.assertComparisonRefuses("phase_order")


class ComparisonContentTest(TripleCase):
    def setUp(self):
        super().setUp()
        self.result = json.loads(self.triple.comparison.read_bytes())

    def test_pairwise_outcomes_are_kept_apart(self):
        q1 = next(r for r in self.result["per_query"] if r["item_id"] == "q-1")
        self.assertEqual(q1["pairwise"]["dense_to_hybrid"]["outcome"], "LOSS")
        self.assertEqual(q1["pairwise"]["dense_to_hybrid_rerank"]["outcome"], "TIE")
        self.assertEqual(q1["pairwise"]["hybrid_to_hybrid_rerank"]["outcome"], "WIN")
        self.assertEqual(self.result["outcome_counts"]["hybrid_to_hybrid_rerank"]["WIN"], 1)

    def test_aggregate_and_deltas(self):
        row = self.result["aggregate"]["metrics"]["sufficiency@1"]
        self.assertEqual(set(row), {"dense", "hybrid", "hybrid_rerank"})
        delta = self.result["aggregate"]["pairwise"]["hybrid_to_hybrid_rerank"]["delta"]["sufficiency@1"]
        self.assertAlmostEqual(delta, (row["hybrid_rerank"] - row["hybrid"]) * 100)
        self.assertEqual(self.result["aggregate"]["pairwise"]["dense_to_hybrid"]["from"], "DENSE")

    def test_the_decision_is_a_measurement_conclusion_that_adopts_nothing(self):
        decision = self.result["decision"]
        self.assertIn("M4-8", decision["scope"])
        self.assertIn("No significance test", decision["statistical_note"])
        self.assertEqual(decision["pairwise"]["hybrid_to_hybrid_rerank"]["verdict"], "COMPLEX_SUPPORTED")
        self.assertEqual(decision["pairwise"]["dense_to_hybrid"]["verdict"], "SIMPLE_PREFERRED")
        self.assertEqual(decision["best_measured_method"], "DENSE")

    def test_latency_is_reported_per_method_and_the_cold_path_is_not_used(self):
        latency = self.result["latency"]
        self.assertEqual(latency["max_p95_ms"].keys(), {"dense", "hybrid", "hybrid_rerank"})
        self.assertTrue(all(latency["acceptable"].values()))
        self.assertIn("rerank", latency["components"]["hybrid_rerank"])
        self.assertNotIn("rerank", latency["components"]["hybrid"])
        self.assertIn("reranker_load", latency["cold_diagnostics_ns"]["hybrid_rerank"])
        delta = latency["retrieval"]["1"]["p95_ms"]["delta"]["hybrid_to_hybrid_rerank"]["delta_ms"]
        self.assertGreater(delta, 20)

    def test_identical_representative_passages_are_reported_as_a_limitation(self):
        self.triple.passage_text = lambda document: "same" if document in ("cal-old", "cal-new") \
            else RERANK_PASSAGE.format(document)
        self.reseal(RERANK, lambda v: v["computation"].update(reranking=self.triple.trace()))
        self.triple.rebuild_comparison()
        limitation = json.loads(self.triple.comparison.read_bytes())["structural_limitations"]
        self.assertIn("q-1", limitation["item_ids_with_indistinguishable_evidence"])
        entry = next(i for i in limitation["items"] if i["item_id"] == "q-1")
        self.assertEqual(entry["identical_passage_groups"][0]["document_ids"], ["cal-new", "cal-old"])
        self.assertTrue(entry["identical_passage_groups"][0]["contains_sufficient_evidence_document"])

    def test_hard_negative_placement_is_recorded_for_every_method(self):
        q1 = next(r for r in self.result["per_query"] if r["item_id"] == "q-1")
        negative = q1["hard_negatives"][0]
        self.assertEqual(negative["document_id"], "cal-old")
        self.assertEqual(negative["rank"], {"dense": 2, "hybrid": 1, "hybrid_rerank": 2})
        moved = self.result["regression_analysis"]["distractors_ranked_higher"]["dense_to_hybrid"]
        # cal-old is both q-1's hard negative and a same-topic non-evidence document.
        self.assertEqual([(m["item_id"], m["kind"]) for m in moved],
                         [("q-1", "hard_negatives"), ("q-1", "same_topic_non_evidence")])


class AdmissionTest(TripleCase):
    """Canonical admission is separate from integrity: where a canonical artifact is created."""

    def test_a_canonical_comparison_is_admitted_at_its_revision_under_a_frozen_protocol(self):
        result = json.loads(self.triple.comparison.read_bytes())
        cmp.admit(result, self.triple.root, head=REVISION)

    def test_head_binding(self):
        result = json.loads(self.triple.comparison.read_bytes())
        self.assertRejects("bound to the current revision", cmp.admit, result, self.triple.root, OTHER_REVISION)

    def test_a_draft_protocol_blocks_admission(self):
        (self.triple.root / integrity.PROTOCOL).write_text("```\nStatus: DRAFT (v1)\n```\n", encoding="utf-8")
        result = json.loads(self.triple.comparison.read_bytes())
        self.assertRejects("FROZEN", cmp.admit, result, self.triple.root, REVISION)

    def test_the_protocol_must_declare_exactly_one_status(self):
        (self.triple.root / integrity.PROTOCOL).write_text(
            "```\nStatus: FROZEN (v1)\n```\n\n```\nStatus: DRAFT (v1)\n```\n", encoding="utf-8")
        self.assertRejects("exactly one Status", integrity.protocol_status, self.triple.root)

    def test_output_destination(self):
        result = json.loads(self.triple.comparison.read_bytes())
        root = self.triple.root
        cmp.output_destination(self.triple.comparison, result, root)
        self.assertRejects("a canonical comparison lives at", cmp.output_destination,
                           root / "evaluation/results/p2-final-comparison-other.json", result, root)
        diagnostic = dict(result, run_class="DIAGNOSTIC")
        self.assertRejects("must not be written into evaluation/results", cmp.output_destination,
                           root / "evaluation/results/x.json", diagnostic, root)
        cmp.output_destination(root / "scratch/x.json", diagnostic, root)

    def test_names(self):
        self.assertEqual(integrity.run_id_for(RERANK, REVISION), "p2-final-hybrid-rerank-kanana-c0-dddddddd")
        self.assertEqual(integrity.comparison_name(REVISION), "p2-final-comparison-dddddddd.json")
        # Covered by the existing allowed-output rule: no change to the source-snapshot filter is needed.
        for name in ("evaluation/results/p2-final-hybrid-rerank-kanana-c0-dddddddd.json",
                     "evaluation/results/p2-final-comparison-dddddddd.json",
                     "evaluation/manifests/run-p2-final-dense-kanana-c0-dddddddd.yaml"):
            self.assertTrue(integrity.is_allowed_output(name), name)
        self.assertFalse(integrity.is_allowed_output("evaluation/failed-runs-p2-final/dddddddd/tombstone.json"))


class DiagnosticComparisonTest(unittest.TestCase):
    def test_a_diagnostic_mismatch_is_recorded_not_hidden(self):
        with tempfile.TemporaryDirectory() as tmp:
            triple = Triple(Path(tmp), run_class="DIAGNOSTIC", python={RERANK: "3.12.15"})
            try:
                triple.build()
                result = json.loads(triple.comparison.read_bytes())
            finally:
                triple.close()
        self.assertEqual(result["run_class"], "DIAGNOSTIC")
        self.assertFalse(result["fairness"]["latency_comparable"])
        self.assertEqual(result["fairness"]["environment_differences"], ["python"])
        self.assertFalse(any(result["latency"]["acceptable"].values()))
        self.assertTrue(all(row["delta_ms"] is None for row in
                            result["latency"]["retrieval"]["1"]["p95_ms"]["delta"].values()))
        self.assertIsNone(cmp.admit(result))  # diagnostic: not admitted as canonical, so not checked


# --------------------------------------------------------- cross-runtime

CHILD = """
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from scripts import phase2_final_comparison as cmp, phase2_final_integrity as integrity
root, mode, patch, paths = Path(sys.argv[2]), sys.argv[3], json.loads(sys.argv[4]), json.loads(sys.argv[5])
integrity.FROZEN_INPUTS = patch["frozen_inputs"]
integrity.CANDIDATE_CONFIG_SHA256 = patch["candidate_sha"]
if mode == "compare":
    runs = {method: root / path for method, path in paths.items()}
    sys.stdout.buffer.write(integrity.canonical_bytes(cmp.compare(runs, root)))
else:
    cmp.verify_comparison(root / paths["comparison"], root)
"""


class CrossRuntimeFinalComparisonTest(unittest.TestCase):
    """Generate under one interpreter, recompute under the other (the M4-4 failed-series lesson).

    Protocol §16 generates the comparison under the application runtime (Python 3.12) and
    runs the final gate under the evaluation runtime (3.10); both must give the same bytes.
    """

    def setUp(self):
        self.interpreters = cross_runtime_interpreters()
        if self.interpreters is None:
            self.skipTest("needs a Python < 3.12 and a Python >= 3.12")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        # Eight answerable items sharing every slice; the fourth has its evidence at dense rank 3,
        # the reciprocal-rank pattern whose built-in float sum() differs between 3.10 and 3.12.
        items = [dict(id=f"q-{n:02d}", query=f"new revision camp day {n}", question_type="ACADEMIC_SCHEDULE",
                      evidence_groups=[{"items": [evidence("cal-new")]}]) for n in range(1, 9)]
        golden = items + [item for item in GOLDEN if not item["evidence_groups"]]
        dense = {i["id"]: ["cal-new", "cal-old", "guide", "fee"] + FILLERS for i in items}
        dense["q-04"] = ["cal-old", "guide", "cal-new", "fee"] + FILLERS
        hybrid = copy.deepcopy(dense)
        hybrid["q-01"] = ["cal-old", "cal-new", "guide", "fee"] + FILLERS
        self.triple = Triple(Path(tmp.name), golden=golden, items=items, dense=dense, hybrid=hybrid)
        self.addCleanup(self.triple.close)
        self.triple.build()

    def child(self, executable, mode, paths):
        patch = {"frozen_inputs": self.triple.frozen_inputs,
                 "candidate_sha": integrity.compact_sha256(CANDIDATE_CONFIG)}
        return subprocess.run([executable, "-I", "-c", CHILD, str(REPO), str(self.triple.root), mode,
                               json.dumps(patch), json.dumps(paths)], capture_output=True, check=True).stdout

    def test_same_comparison_bytes_on_both_sides_of_the_sum_change(self):
        stored = self.triple.comparison.read_bytes()
        mean = json.loads(stored)["slices"]["question_type:ACADEMIC_SCHEDULE"]["means"]["reciprocal_rank"]["dense"]
        # fsum / 8; Python 3.10's built-in sum() would give 0.9166666666666667 here.
        self.assertEqual(mean, 0.9166666666666666, "fixture no longer exercises the last-bit drift")
        paths = {m: p.relative_to(self.triple.root).as_posix() for m, p in self.triple.results.items()}
        for exe in self.interpreters:
            with self.subTest(interpreter=exe):
                self.assertEqual(self.child(exe, "compare", paths), stored)
                self.child(exe, "verify", {"comparison": self.triple.comparison.relative_to(
                    self.triple.root).as_posix()})
        self.assertEqual(self.triple.triple_errors(), [])


# ------------------------------------------------------------ decision rule


def decision_inputs(suff, mrr=None, recall=None, regressed=(), acceptable=(True, True, True)):
    """Synthetic aggregate / rows / latency for `decide`: suff = {method_key: [S@1, S@3, S@5]}."""
    keys = ("dense", "hybrid", "hybrid_rerank")
    metric = {}
    for index, key in enumerate(("1", "3", "5")):
        metric[f"sufficiency@{key}"] = {m: suff[m][index] for m in keys}
        metric[f"document_recall_macro@{key}"] = {m: (recall or {}).get(m, 1.0) for m in keys}
    metric["mrr"] = {m: (mrr or {}).get(m, 0.9) for m in keys}
    rows = [{"item_id": "q", "pairwise": {pair_key: {"sufficiency_regressed": pair_key in regressed}
                                          for pair_key in cmp.PAIR_KEYS.values()}}]
    return ({"metrics": metric, "evaluable_item_count": 12, "item_weight_pp": 100 / 12}, rows,
            {"acceptable": dict(zip(keys, acceptable))})


SAME = [1.0, 1.0, 1.0]
HIGHER = [1.0, 1.0, 1.0]
LOWER = [0.75, 1.0, 1.0]


class DecisionRuleTest(unittest.TestCase):
    def decide(self, *args, **kwargs):
        return cmp.decide(*decision_inputs(*args, **kwargs))

    def test_all_equal_prefers_the_simplest_pipeline(self):
        decision = self.decide({"dense": SAME, "hybrid": SAME, "hybrid_rerank": SAME})
        self.assertEqual(decision["decision"], "DENSE_BEST_MEASURED")
        self.assertEqual({v["verdict"] for v in decision["pairwise"].values()}, {"SIMPLE_PREFERRED"})

    def test_the_reranked_pipeline_wins_only_by_beating_both(self):
        decision = self.decide({"dense": LOWER, "hybrid": LOWER, "hybrid_rerank": HIGHER})
        self.assertEqual(decision["decision"], "HYBRID_RERANK_BEST_MEASURED")

    def test_hybrid_wins_when_the_reranker_adds_nothing(self):
        decision = self.decide({"dense": LOWER, "hybrid": HIGHER, "hybrid_rerank": HIGHER})
        self.assertEqual(decision["decision"], "HYBRID_BEST_MEASURED")
        self.assertEqual(decision["pairwise"]["hybrid_to_hybrid_rerank"]["verdict"], "SIMPLE_PREFERRED")

    def test_dense_wins_when_both_stages_regress(self):
        decision = self.decide({"dense": HIGHER, "hybrid": LOWER, "hybrid_rerank": LOWER})
        self.assertEqual(decision["decision"], "DENSE_BEST_MEASURED")

    def test_an_item_level_regression_vetoes_the_improvement(self):
        decision = self.decide({"dense": LOWER, "hybrid": LOWER, "hybrid_rerank": HIGHER},
                               regressed=("dense_to_hybrid_rerank",))
        self.assertEqual(decision["pairwise"]["dense_to_hybrid_rerank"]["verdict"], "INCONCLUSIVE")
        self.assertEqual(decision["decision"], "INCONCLUSIVE")
        self.assertEqual(decision["pairwise"]["dense_to_hybrid_rerank"]["sufficiency_regressed_items"], ["q"])

    def test_a_latency_miss_makes_the_improvement_inconclusive(self):
        decision = self.decide({"dense": LOWER, "hybrid": LOWER, "hybrid_rerank": HIGHER},
                               acceptable=(True, True, False))
        self.assertEqual(decision["pairwise"]["dense_to_hybrid_rerank"]["latency_of_complex"],
                         "LATENCY_NOT_ACCEPTABLE")
        self.assertEqual(decision["decision"], "INCONCLUSIVE")

    def test_mixed_primary_is_inconclusive(self):
        decision = self.decide({"dense": [1.0, 0.9, 1.0], "hybrid": [0.9, 1.0, 1.0], "hybrid_rerank": SAME})
        self.assertEqual(decision["pairwise"]["dense_to_hybrid"]["primary"], "PRIMARY_MIXED")
        self.assertEqual(decision["pairwise"]["dense_to_hybrid"]["verdict"], "INCONCLUSIVE")

    def test_a_secondary_only_gain_is_not_a_success(self):
        decision = self.decide({"dense": SAME, "hybrid": SAME, "hybrid_rerank": SAME},
                               mrr={"dense": 0.9, "hybrid": 0.95, "hybrid_rerank": 0.9})
        pair = decision["pairwise"]["dense_to_hybrid"]
        self.assertEqual((pair["primary"], pair["secondary"], pair["verdict"]),
                         ("PRIMARY_TIE", "SECONDARY_IMPROVED", "INCONCLUSIVE"))
        self.assertTrue(pair["secondary_used"])

    def test_secondary_is_not_used_unless_the_primary_ties(self):
        decision = self.decide({"dense": LOWER, "hybrid": HIGHER, "hybrid_rerank": HIGHER},
                               mrr={"dense": 0.9, "hybrid": 0.5, "hybrid_rerank": 0.5})
        self.assertFalse(decision["pairwise"]["dense_to_hybrid"]["secondary_used"])
        self.assertEqual(decision["pairwise"]["dense_to_hybrid"]["verdict"], "COMPLEX_SUPPORTED")

    def test_the_winner_synthesis_examples(self):
        """Protocol §9.2, with A = DENSE, B = HYBRID, C = HYBRID_RERANK."""
        def verdict(simple, complex_, winner):
            return {"simple": simple, "complex": complex_, "beats": winner}

        A, B, C = DENSE, HYBRID, RERANK
        cases = {
            "C beats A and B": ((A, B, None), (A, C, C), (B, C, C), C),
            "C beats A, ties B": ((A, B, None), (A, C, C), (B, C, None), None),
            "A beats B, ties C": ((A, B, A), (A, C, None), (B, C, None), None),
            "A beats B, B beats C, C beats A": ((A, B, A), (A, C, C), (B, C, B), None),
            "A beats B and C": ((A, B, A), (A, C, A), (B, C, None), A),
            "B beats A, C beats B": ((A, B, B), (A, C, C), (B, C, C), C),
            "B beats A, A beats C, B beats C": ((A, B, B), (A, C, A), (B, C, B), B),
            "nothing is decided": ((A, B, None), (A, C, None), (B, C, None), None),
        }
        for name, (*pairs, expected) in cases.items():
            with self.subTest(case=name):
                self.assertEqual(cmp.synthesize([verdict(*p) for p in pairs]), expected)

    def test_only_a_unique_winner_becomes_a_decision(self):
        self.assertEqual(self.decide({"dense": SAME, "hybrid": SAME, "hybrid_rerank": LOWER})["decision"],
                         "DENSE_BEST_MEASURED")
        # C ties B and beats A on the primary metric: C does not beat both, B does not beat A or C.
        decision = self.decide({"dense": LOWER, "hybrid": HIGHER, "hybrid_rerank": HIGHER})
        self.assertEqual(decision["pairwise"]["hybrid_to_hybrid_rerank"]["verdict"], "SIMPLE_PREFERRED")
        self.assertEqual(decision["decision"], "HYBRID_BEST_MEASURED")

    def test_a_cycle_free_relation_yields_at_most_one_best_method(self):
        # R beats H and H beats D, but D vs R is inconclusive: nobody beats everyone.
        decision = self.decide({"dense": [1.0, 0.9, 1.0], "hybrid": [0.9, 0.9, 1.0], "hybrid_rerank": [0.95, 1.0, 1.0]})
        self.assertIsNone(decision["best_measured_method"])
        self.assertEqual(decision["decision"], "INCONCLUSIVE")


# ------------------------------------------------- failed-series quarantine


class FailedSeriesTest(TripleCase):
    """Protocol §13: a failed final series is REJECTED and needs a FULL rerun from a new revision."""

    def preserve(self, methods=integrity.METHODS, with_comparison=True, with_manifests=True):
        root = self.triple.root
        directory = root / integrity.FAILED_RUNS_DIR / REVISION[:8]
        directory.mkdir(parents=True)
        preserved, runs = {}, {}
        for method in integrity.METHODS:
            run_id = integrity.run_id_for(method, REVISION)
            runs[method] = {"run_id": run_id, "result": None}
            if method in methods:
                shutil.move(str(self.triple.results[method]), directory / f"{run_id}.json")
                runs[method]["result"] = f"{run_id}.json"
                preserved[f"{run_id}.json"] = sha((directory / f"{run_id}.json").read_bytes())
                if with_manifests:
                    shutil.move(str(self.triple.manifests[method]), directory / f"run-{run_id}.yaml")
                    preserved[f"run-{run_id}.yaml"] = sha((directory / f"run-{run_id}.yaml").read_bytes())
        if with_comparison:
            name = integrity.comparison_name(REVISION)
            shutil.move(str(self.triple.comparison), directory / name)
            preserved[name] = sha((directory / name).read_bytes())
        tombstone = {"schema_version": integrity.TOMBSTONE_SCHEMA, "kind": integrity.TOMBSTONE_KIND,
                     "source_revision": REVISION, "benchmark_series_id": integrity.SERIES_ID, "runs": runs,
                     "failure": {"stage": "FINAL_PAIRING", "gate": "scripts.phase2_final_validate",
                                 "reason": "fixture"},
                     "canonical_status": "REJECTED", "canonical_decision": None, "rerun_required": "FULL",
                     "preserved_artifacts": preserved}
        (directory / integrity.TOMBSTONE).write_bytes(integrity.canonical_bytes(tombstone))
        return directory

    def rewrite_tombstone(self, directory, mutate):
        rewrite(directory / integrity.TOMBSTONE, mutate)

    def test_a_valid_tombstone_rejects_the_series(self):
        self.preserve()
        rejected = integrity.rejected_series(self.triple.root)
        self.assertIn((REVISION, integrity.SERIES_ID), rejected)
        self.assertRejects("previously rejected", integrity.require_admissible, REVISION, integrity.SERIES_ID,
                           self.triple.root)
        integrity.require_admissible(OTHER_REVISION, integrity.SERIES_ID, self.triple.root)
        integrity.require_admissible(REVISION, "another-series", self.triple.root)

    def test_a_quarantined_series_is_not_admitted_anywhere(self):
        self.preserve(with_comparison=False, with_manifests=False)
        # Restoring the result files does not release the series.
        for method in integrity.METHODS:
            shutil.copy(next((self.triple.root / integrity.FAILED_RUNS_DIR / REVISION[:8]).glob(
                f"{integrity.run_id_for(method, REVISION)}.json")), self.triple.results[method])
        self.assertRejects("previously rejected", cmp.admit, self.compare(), self.triple.root, REVISION)
        self.assertRejects("previously rejected", lambda: pm.publish(self.triple.results[HYBRID],
                                                                     root=self.triple.root))

    def test_partial_failure_keeps_the_crashed_run_without_a_result(self):
        directory = self.preserve(methods=(DENSE, HYBRID), with_comparison=False, with_manifests=False)
        tombstone = integrity.load_tombstone(directory, self.triple.root)
        self.assertIsNone(tombstone["runs"][RERANK]["result"])
        self.assertEqual(tombstone["rerun_required"], "FULL")

    def test_only_a_full_rerun_is_recorded(self):
        directory = self.preserve()
        self.rewrite_tombstone(directory, lambda v: v.update(rerun_required="PARTIAL"))
        self.assertRejects("FULL rerun", integrity.load_tombstone, directory, self.triple.root)

    def test_a_failed_series_has_no_canonical_decision(self):
        directory = self.preserve()
        self.rewrite_tombstone(directory, lambda v: v.update(canonical_decision="DENSE_BEST_MEASURED"))
        self.assertRejects("no canonical decision", integrity.load_tombstone, directory, self.triple.root)

    def test_a_full_rerun_is_the_same_series_at_a_new_revision(self):
        """Series identity is the benchmark definition; the attempt is revision + run_id + result hash."""
        self.preserve()
        again = Triple(self.triple.root, revision=OTHER_REVISION)
        self.addCleanup(again.close)
        again.build()
        self.assertEqual(rm.load(again.manifests[DENSE])["benchmark_series_id"], integrity.SERIES_ID)
        self.assertEqual(again.triple_errors(), [])  # the quarantined attempt does not block the new one
        self.assertIn((REVISION, integrity.SERIES_ID), integrity.rejected_series(self.triple.root))
        # No new field tells the attempts apart: the identity is already in the existing ones.
        first, second = (integrity.run_id_for(DENSE, r) for r in (REVISION, OTHER_REVISION))
        self.assertNotEqual(first, second)
        self.assertNotEqual(rm.load(again.manifests[DENSE])["artifacts"]["result_sha256"], sha(
            (self.triple.root / integrity.FAILED_RUNS_DIR / REVISION[:8] / f"{first}.json").read_bytes()))

    def test_two_attempts_of_the_series_are_never_one_collection(self):
        again = Triple(self.triple.root, revision=OTHER_REVISION)
        self.addCleanup(again.close)
        again.build()
        # The failed attempt's manifests were not moved away: one collection now holds a method twice.
        errors = rm.validate_collection([*self.triple.manifests.values(), again.manifests[DENSE]],
                                        root=self.triple.root)
        self.assertTrue(any("method DENSE is recorded by more than one run" in e for e in errors), errors)

    def test_tombstone_identity_must_match_its_artifacts(self):
        directory = self.preserve()
        self.rewrite_tombstone(directory, lambda v: v.update(benchmark_series_id="another-series"))
        self.assertRejects("does not match", integrity.load_tombstone, directory, self.triple.root)

    def test_changed_preserved_bytes_and_unlisted_files_are_refused(self):
        directory = self.preserve()
        (directory / "extra.json").write_text("{}", encoding="utf-8")
        self.assertRejects("not recorded", integrity.load_tombstone, directory, self.triple.root)
        (directory / "extra.json").unlink()
        victim = directory / f"{integrity.run_id_for(HYBRID, REVISION)}.json"
        victim.write_bytes(victim.read_bytes() + b" ")
        self.assertRejects("changed", integrity.load_tombstone, directory, self.triple.root)

    def test_a_malformed_tombstone_stops_the_final_gate(self):
        self.preserve(with_comparison=False, with_manifests=False)
        (self.triple.root / integrity.FAILED_RUNS_DIR / REVISION[:8] / integrity.TOMBSTONE).write_text("{}")
        errors = pv.validate_triple(self.triple.manifests[DENSE], self.triple.manifests[HYBRID],
                                    self.triple.manifests[RERANK], self.triple.comparison, root=self.triple.root)
        self.assertTripleHasError("quarantine", errors)

    def test_m44_quarantine_directory_is_independent(self):
        self.assertNotEqual(integrity.FAILED_RUNS_DIR, "evaluation/failed-runs")
        self.preserve()
        self.assertEqual(integrity.base.rejected_series(self.triple.root), {})


# ------------------------------------------- committed artifacts, read-only


class CommittedArtifactTest(unittest.TestCase):
    """The frozen values equal what the committed M4-4 canonical artifacts recorded, and M4-4 is unchanged."""

    HYBRID_RESULT = REPO / "evaluation/results/p2-hybrid-kanana-c0-73547235.json"
    COMPARISON = REPO / "evaluation/results/p2-comparison-73547235.json"

    def setUp(self):
        if not self.HYBRID_RESULT.is_file():
            self.skipTest("M4-4 canonical artifacts are not present")
        self.hybrid = json.loads(self.HYBRID_RESULT.read_bytes())
        self.comparison = json.loads(self.COMPARISON.read_bytes())

    def test_frozen_inputs_equal_the_m44_canonical_run(self):
        recorded = self.hybrid["computation"]["inputs"]
        for name, frozen in REAL_FROZEN_INPUTS.items():
            with self.subTest(input=name):
                self.assertEqual({k: recorded[name][k] for k in frozen}, frozen)

    def test_frozen_controls_equal_the_m44_canonical_run(self):
        c = self.hybrid["computation"]
        self.assertEqual(c["code_constants"], integrity.FROZEN_HYBRID)
        self.assertEqual(c["candidate_guard"]["config_sha256"], integrity.CANDIDATE_CONFIG_SHA256)
        self.assertEqual(integrity.compact_sha256(c["candidate"]["config"]), integrity.CANDIDATE_CONFIG_SHA256)
        self.assertEqual((c["retrieval"]["k_values"], c["retrieval"]["k_max"]),
                         (list(integrity.K_VALUES), integrity.K_MAX))
        self.assertEqual(c["retrieval"]["candidate_depth"], integrity.FROZEN_HYBRID["candidate_depth"])
        self.assertEqual(c["retrieval"]["sparse"]["scoring_id"], integrity.FROZEN_HYBRID["scoring_id"])
        self.assertEqual(c["retrieval"]["fusion"]["fusion_id"], integrity.FROZEN_HYBRID["fusion_id"])

    def test_frozen_latency_protocol_equals_the_m44_canonical_run(self):
        protocol = self.hybrid["latency"]["protocol"]
        self.assertEqual((protocol["warmup_passes"], protocol["measured_passes"]),
                         (integrity.WARMUP_PASSES, integrity.MEASURED_PASSES))
        self.assertEqual(self.comparison["latency"]["target_ms"], integrity.LATENCY_TARGET_MS)
        self.assertEqual(self.hybrid["environment_guard"]["reference_profile"]["device"], "cuda")

    def test_evaluable_partition_is_the_one_the_protocol_discloses(self):
        evaluation = self.hybrid["computation"]["evaluation"]
        self.assertEqual(evaluation["evaluable_item_count"], 12)
        self.assertEqual([i["item_id"] for i in evaluation["excluded_items"]], ["gd-010", "gd-011", "gd-014"])

    def test_frozen_reranker_equals_the_production_adapter_constants(self):
        text = (REPO / "src/dask/infrastructure/reranking/transformers_bge.py").read_text(encoding="utf-8")
        constant = lambda name: re.search(rf'^{name} = "?([^"\n]+)"?$', text, re.MULTILINE).group(1)  # noqa: E731
        frozen = integrity.FROZEN_RERANKER
        self.assertEqual(constant("MODEL_ID"), frozen["model"])
        self.assertEqual(constant("MODEL_REVISION"), frozen["revision"])
        self.assertEqual(constant("DTYPE"), frozen["config"]["dtype"])
        self.assertEqual(constant("DEVICE"), frozen["config"]["device"])
        self.assertEqual(int(constant("MAX_LENGTH")), frozen["config"]["max_pair_tokens"])
        self.assertIn("class TransformersBgeReranker", text)
        self.assertEqual(frozen["implementation"].split(":")[0], "dask.infrastructure.reranking.transformers_bge")

    def test_m44_tooling_and_artifacts_are_byte_unchanged(self):
        self.assertEqual(sha((REPO / "scripts/phase2_comparison.py").read_bytes()),
                         self.comparison["orchestration"]["sha256"])
        self.assertEqual(sha((REPO / "scripts/phase2_runner.py").read_bytes()),
                         self.hybrid["orchestration"]["sha256"])
        self.assertEqual(sha((REPO / "docs/evaluation/phase2-hybrid-benchmark-protocol.md").read_bytes()),
                         self.comparison["protocol"]["sha256"])
        for name in ("p2-dense-kanana-c0-73547235.json", "p2-hybrid-kanana-c0-73547235.json"):
            integrity.base.verify_run((REPO / "evaluation/results" / name).read_bytes(), name)

    def test_m44_pair_still_validates_under_the_extended_manifest_validator(self):
        for name in ("run-p2-dense-kanana-c0-73547235.yaml", "run-p2-hybrid-kanana-c0-73547235.yaml"):
            self.assertEqual(rm.validate_manifest(REPO / "evaluation/manifests" / name), [])

    def test_the_protocol_declares_one_status_and_its_version(self):
        text = (REPO / integrity.PROTOCOL).read_text(encoding="utf-8")
        self.assertEqual(rm.PLAN_VERSION.findall(text), [integrity.PROTOCOL_VERSION])
        self.assertIn(integrity.protocol_status(REPO), ("DRAFT", "FROZEN"))


if __name__ == "__main__":
    unittest.main()
