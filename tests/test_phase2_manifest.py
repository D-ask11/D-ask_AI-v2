"""Phase 2 Run Manifest emitter: a result artifact becomes a valid v0.2 manifest.

Synthetic fixture values; they describe record shape, not benchmark results.
"""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

try:
    from scripts import phase2_integrity as integrity
    from scripts import phase2_manifest as pm
    from scripts import run_manifest as rm
    from tests.test_run_manifest import FUSION, SPARSE, Fixture, component
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class Phase2ManifestEmitterTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fx = Fixture(Path(tmp.name))
        root = self.fx.root
        self.artifact = dict(
            schema_version=integrity.RUN_SCHEMA, kind=integrity.RUN_KIND, run_class="CANONICAL",
            run_id="p2-hybrid-kanana-c0-bbbbbbbb",
            stage="P2_METHOD_COMPARISON", method="HYBRID",
            computation=dict(
                protocol=dict(path="docs/plan.md", version="v0.1", sha256=sha(root / "docs/plan.md")),
                inputs=dict(
                    corpus=dict(path="corpus/manifest.jsonl", version="corpus-x",
                                sha256=sha(root / "corpus/manifest.jsonl")),
                    golden=dict(path="golden/golden.jsonl", version="golden-x",
                                sha256=sha(root / "golden/golden.jsonl"))),
                benchmark_series_id="series-p2",
                controls=dict(parser=component("P0"), chunking=component("C0"),
                              search_store=component("S0")),
                candidate=dict(candidate_id="m", provider="local", model="org/m", version="c" * 40,
                               config=dict(pooling="mean")),
                retrieval=dict(method="HYBRID", k_values=[1, 3, 5], k_max=7, candidate_depth=20,
                               sparse=copy.deepcopy(SPARSE), fusion=copy.deepcopy(FUSION)),
                evaluation=dict(evaluable_item_count=2, evaluable_item_ids=["q-1", "q-2"],
                                excluded_items=[dict(item_id="q-3", reason_code="UNANSWERABLE",
                                                     blocking_document_ids=[], detail=None)],
                                document_eligibility=[dict(document_id=d, eligible=True, reason_code=None,
                                                           detail=None) for d in ("doc-a", "doc-b", "doc-c")])),
            environment=dict(cpu="cpu-x", accelerator="gpu-x", memory_total_bytes=1024, os="os-x",
                             python="3.12.0", dependency_lock=dict(path="deps.lock", sha256=sha(root / "deps.lock"))),
            provenance=dict(source_revision="b" * 40, working_tree_dirty=False))

    def write(self, artifact):
        """The runner's output form: sealed, canonical bytes, named by run_id."""
        sealed = integrity.seal_run(artifact)
        return self.fx.write(f"evaluation/results/{sealed['run_id']}.json",
                             integrity.canonical_bytes(sealed).decode("utf-8"))

    def emit(self, artifact):
        path = self.write(artifact)
        manifest, _ = pm.build(path, root=self.fx.root, created_at="2026-01-01T00:00:00Z")
        return manifest

    def test_emitted_hybrid_manifest_is_valid(self):
        manifest = self.emit(self.artifact)
        self.assertEqual(manifest["schema_version"], "run-manifest-v0.2")
        self.assertEqual(pm.shape_errors(manifest), [])
        path = self.fx.save(manifest)
        self.assertEqual(rm.validate_manifest(
            path, root=self.fx.root, git_blob_reader=self.fx.git_blob
        ), [])

    def test_emitted_dense_manifest_is_valid(self):
        artifact = copy.deepcopy(self.artifact)
        artifact["computation"]["retrieval"].update(method="DENSE", candidate_depth=None, sparse=None, fusion=None)
        artifact.update(method="DENSE", run_id="p2-dense-kanana-c0-bbbbbbbb")
        path = self.fx.save(self.emit(artifact))
        self.assertEqual(rm.validate_manifest(
            path, root=self.fx.root, git_blob_reader=self.fx.git_blob
        ), [])

    def test_contradictory_record_is_caught_before_publication(self):
        artifact = copy.deepcopy(self.artifact)
        artifact["computation"]["retrieval"]["fusion"] = None
        errors = pm.shape_errors(self.emit(artifact))
        self.assertTrue(any("method=HYBRID requires retrieval.fusion" in e for e in errors), errors)

    def test_diagnostic_run_gets_no_manifest(self):
        path = self.write(dict(self.artifact, run_class="DIAGNOSTIC"))
        with self.assertRaises(pm.ManifestBuildError):
            pm.publish(path)

    def test_unsealed_result_is_refused(self):
        path = self.fx.write("evaluation/results/p2-hybrid-kanana-c0-bbbbbbbb.json", json.dumps(self.artifact))
        with self.assertRaises(integrity.IntegrityError):
            pm.build(path, root=self.fx.root)


if __name__ == "__main__":
    unittest.main()
