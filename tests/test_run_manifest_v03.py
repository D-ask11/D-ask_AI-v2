"""Run Manifest Specification v0.3 contract tests (M4-7): HYBRID_RERANK and the reranker record.

Synthetic fixture values describe record shape only; they are not technology choices or
benchmark results. The v0.3 schema is structural: the protocol, not the manifest spec, owns
which reranker / revision / dtype is the expected one (`tests/test_phase2_final.py`). The
result mirror (RM11) of a full final result is exercised there as well; here the result file
is a stand-in, so the one RM11 "P2 result integrity" error it causes is filtered out.
"""
import copy
import hashlib
import json
import unittest

try:
    from scripts import phase2_final_integrity as final_integrity
    from scripts import phase2_manifest as pm
    from scripts import run_manifest as rm
    from tests.test_run_manifest import FUSION, SPARSE, Base, component, phase2
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc

RERANKER = dict(
    reranker_id="reranker-x", provider="local", model="org/reranker-x", revision="a" * 40,
    implementation="fixture.rerank:Reranker", version="git-blob:" + "b" * 40,
    config=dict(dtype="float16", device="cuda", max_pair_tokens=2048, trust_remote_code=False,
                score_semantics="raw-logit-higher-is-better", input_semantics="query-and-representative-passage-pair"))
STAGE = "P2_FINAL_RETRIEVAL_COMPARISON"


def slug(method):
    return method.lower().replace("_", "-")


def final(fx, label, method="HYBRID_RERANK", **retrieval):
    """A v0.3 P2_FINAL_RETRIEVAL_COMPARISON manifest; `label` only keeps fixtures apart."""
    revision = hashlib.sha1(f"{label}/{method}".encode()).hexdigest()
    run_id = f"p2-final-{slug(method)}-kanana-c0-{revision[:8]}"
    manifest = fx.stage2(run_id)
    (fx.root / manifest["artifacts"]["result_path"]).unlink()
    manifest["environment"]["source_revision"] = revision
    manifest["environment"]["hardware"]["accelerator"] = "gpu-x"
    manifest.update(schema_version="run-manifest-v0.3", stage=STAGE)
    manifest["candidate"]["embedding"] = dict(
        candidate_id="model-p2", provider="local", model="org/model-p2", version="c" * 40,
        config=dict(pooling="mean"))
    hybrid = method != "DENSE"
    manifest["retrieval"] = dict(
        method=method, k_values=[1, 3, 5], k_max=7,
        candidate_depth=20 if hybrid else None,
        sparse=copy.deepcopy(SPARSE) if hybrid else None,
        fusion=copy.deepcopy(FUSION) if hybrid else None,
        reranker=copy.deepcopy(RERANKER) if method == "HYBRID_RERANK" else None)
    manifest["retrieval"].update(retrieval)
    result_path = f"evaluation/results/{run_id}.json"
    written = fx.write(result_path, json.dumps({"stand-in": run_id}))
    manifest["artifacts"] = dict(result_path=result_path, result_sha256=hashlib.sha256(written.read_bytes()).hexdigest())
    return manifest


class V03Base(Base):
    def errors(self, manifest, **save):
        """Every error except the stand-in result's seal check (exercised with real results elsewhere)."""
        return [e for e in self.manifest_errors(manifest, **save) if "P2 result integrity" not in e]

    def reranker_errors(self, label, mutate):
        manifest = final(self.fx, label)
        mutate(manifest["retrieval"]["reranker"])
        return self.errors(manifest)


class ManifestV03Test(V03Base):
    """Spec v0.3 §4.0 / §4.5.2 / §5.5."""

    def test_the_three_methods_are_valid(self):
        for method in ("DENSE", "HYBRID", "HYBRID_RERANK"):
            with self.subTest(method=method):
                self.assertEqual(self.errors(final(self.fx, f"valid-{method}", method)), [])

    def test_the_final_stage_belongs_to_v03_only(self):
        manifest = final(self.fx, "stage-v02")
        manifest["schema_version"] = "run-manifest-v0.2"
        manifest["retrieval"].pop("reranker")
        self.assertRule(self.errors(manifest), "RM1", "stage")
        self.assertRule(self.errors(manifest), "RM1", "retrieval/method")

    def test_v01_manifests_stay_valid_and_cannot_carry_v03_fields(self):
        self.assertEqual(self.manifest_errors(self.fx.stage2("v01-run")), [])
        manifest = self.fx.stage2("v01-reranker")
        manifest["retrieval"]["reranker"] = None
        self.assertRule(self.manifest_errors(manifest), "RM1", "Additional properties")
        manifest = self.fx.stage2("v01-rerank-method")
        manifest["retrieval"]["method"] = "HYBRID_RERANK"
        self.assertRule(self.manifest_errors(manifest), "RM1", "retrieval/method")

    def test_v02_manifests_stay_valid_and_cannot_carry_v03_fields(self):
        self.assertEqual(self.manifest_errors(phase2(self.fx, "v02-dense", "DENSE")), [])
        self.assertEqual(self.manifest_errors(phase2(self.fx, "v02-hybrid")), [])
        manifest = phase2(self.fx, "v02-reranker")
        manifest["retrieval"]["reranker"] = None
        self.assertRule(self.manifest_errors(manifest), "RM1", "Additional properties")
        manifest = phase2(self.fx, "v02-rerank-method")
        manifest["retrieval"]["method"] = "HYBRID_RERANK"
        self.assertRule(self.manifest_errors(manifest), "RM1", "retrieval/method")

    def test_v03_requires_the_reranker_key_even_for_dense(self):
        manifest = final(self.fx, "no-key", "DENSE")
        del manifest["retrieval"]["reranker"]
        self.assertRule(self.errors(manifest), "RM1", "'reranker' is a required property")

    def test_the_m44_stage_keeps_its_meaning_under_v03(self):
        manifest = final(self.fx, "m44-stage", "HYBRID_RERANK")
        manifest["stage"] = "P2_METHOD_COMPARISON"
        self.assertRule(self.errors(manifest), "RM3", "compares DENSE and HYBRID only")
        manifest = final(self.fx, "m44-hybrid", "HYBRID")
        manifest["stage"] = "P2_METHOD_COMPARISON"
        self.assertNotIn("RM3", {e.split(":")[0] for e in self.errors(manifest)})

    def test_phase1_stages_stay_dense_only(self):
        manifest = final(self.fx, "stage2-rerank")
        manifest["stage"] = "STAGE_2"
        self.assertRule(self.errors(manifest), "RM3", "requires retrieval.method = DENSE")

    def test_the_final_stage_requires_c0_controls_and_evaluation(self):
        manifest = final(self.fx, "final-c1")
        manifest["controls"]["chunking"] = component("C1", size=400)
        self.assertRule(self.errors(manifest), "RM3", "controls.chunking.control_id = C0")
        manifest = final(self.fx, "final-no-eval")
        manifest["evaluation"] = None
        self.assertRule(self.errors(manifest), "RM3", "requires evaluation")


class MethodInvariantTest(V03Base):
    """Spec §4.5.2: DENSE / HYBRID / HYBRID_RERANK null patterns."""

    def test_dense_records_no_hybrid_field_and_no_reranker(self):
        manifest = final(self.fx, "dense-reranker", "DENSE", reranker=copy.deepcopy(RERANKER))
        self.assertRule(self.errors(manifest), "RM7", "method=DENSE must not record retrieval.reranker")
        manifest = final(self.fx, "dense-fusion", "DENSE", fusion=copy.deepcopy(FUSION))
        self.assertRule(self.errors(manifest), "RM7", "retrieval.fusion")

    def test_hybrid_records_no_reranker(self):
        manifest = final(self.fx, "hybrid-reranker", "HYBRID", reranker=copy.deepcopy(RERANKER))
        self.assertRule(self.errors(manifest), "RM7", "method=HYBRID must not record retrieval.reranker")

    def test_hybrid_rerank_requires_a_reranker(self):
        self.assertRule(self.errors(final(self.fx, "rr-none", reranker=None)), "RM7",
                        "method=HYBRID_RERANK requires retrieval.reranker")

    def test_hybrid_rerank_requires_the_hybrid_stages(self):
        for field in ("candidate_depth", "sparse", "fusion"):
            with self.subTest(field=field):
                manifest = final(self.fx, f"rr-no-{field.replace('_', '-')}", **{field: None})
                self.assertRule(self.errors(manifest), "RM7", f"method=HYBRID_RERANK requires retrieval.{field}")

    def test_hybrid_rerank_keeps_the_hybrid_consistency_checks(self):
        self.assertRule(self.errors(final(self.fx, "rr-shallow", candidate_depth=5)), "RM7",
                        "candidate_depth 5 must be >= k_max 7")
        self.assertRule(self.errors(final(self.fx, "rr-rrf", fusion=dict(FUSION, config=dict(k=20)))), "RM7",
                        "contradicts fusion_id")

    def test_candidate_depth_is_k_independent(self):
        # K applies to the final ranking; the reranker sees `candidate_depth` documents.
        self.assertEqual(self.errors(final(self.fx, "rr-depth", candidate_depth=7)), [])


class RerankerRecordTest(V03Base):
    """Spec §4.5.2: the record is structural; the protocol pins its expected values."""

    def test_missing_fields(self):
        for field in ("reranker_id", "provider", "model", "revision", "implementation", "version", "config"):
            with self.subTest(field=field):
                errors = self.reranker_errors(f"miss-{field.replace('_', '-')}", lambda r: r.pop(field))
                self.assertRule(errors, "RM1", f"'{field}' is a required property")

    def test_unknown_field(self):
        self.assertRule(self.reranker_errors("extra", lambda r: r.update(extra=1)), "RM1", "extra")

    def test_wrong_type(self):
        manifest = final(self.fx, "rr-string", reranker="BAAI/bge-reranker-v2-m3")
        self.assertRule(self.errors(manifest), "RM1", "reranker")
        for field, value in (("model", 3), ("implementation", ""), ("provider", None), ("config", "fp16")):
            with self.subTest(field=field):
                errors = self.reranker_errors(f"type-{field}", lambda r: r.update({field: value}))
                self.assertRule(errors, "RM1", "retrieval/reranker")

    def test_revision_shape(self):
        for label, value in (("short", "953dc6f"), ("upper", "A" * 40), ("tag", "main"), ("long", "a" * 41),
                             ("blank", ""), ("number", 953)):
            with self.subTest(revision=label):
                errors = self.reranker_errors(f"rev-{label}", lambda r: r.update(revision=value))
                self.assertRule(errors, "RM1", "retrieval/reranker/revision")

    def test_moving_aliases_are_not_versions(self):
        errors = self.reranker_errors("moving-version", lambda r: r.update(version="latest"))
        self.assertRule(errors, "RM5", "retrieval.reranker.version")

    def test_config_vocabulary_and_types(self):
        cases = {
            "dtype-alias": ("dtype", "fp16"), "dtype-int": ("dtype", 16), "dtype-none": ("dtype", None),
            "device-gpu": ("device", "gpu"), "device-int": ("device", 0),
            "tokens-str": ("max_pair_tokens", "2048"), "tokens-zero": ("max_pair_tokens", 0),
            "tokens-negative": ("max_pair_tokens", -1), "tokens-bool": ("max_pair_tokens", True),
            "tokens-nan": ("max_pair_tokens", float("nan")), "tokens-inf": ("max_pair_tokens", float("inf")),
            "tokens-frac": ("max_pair_tokens", 2048.5),
            "remote-str": ("trust_remote_code", "false"), "remote-none": ("trust_remote_code", None),
            "score-blank": ("score_semantics", ""), "input-int": ("input_semantics", 1),
        }
        for label, (key, value) in cases.items():
            with self.subTest(case=label):
                errors = self.reranker_errors(f"cfg-{label}", lambda r: r["config"].update({key: value}))
                self.assertRule(errors, "RM1", f"retrieval/reranker/config/{key}")

    def test_missing_config_keys(self):
        for key in ("dtype", "device", "max_pair_tokens", "trust_remote_code", "score_semantics", "input_semantics"):
            with self.subTest(key=key):
                errors = self.reranker_errors(f"cfgmiss-{key.replace('_', '-')}", lambda r: r["config"].pop(key))
                self.assertRule(errors, "RM1", f"'{key}' is a required property")

    def test_non_finite_numbers_anywhere_in_the_config_are_refused(self):
        for label, value in (("nan", float("nan")), ("inf", float("inf")), ("ninf", float("-inf"))):
            with self.subTest(value=label):
                errors = self.reranker_errors(f"finite-{label}", lambda r: r["config"].update(temperature=value))
                self.assertRule(errors, "RM7", "finite numbers only")

    def test_extra_config_keys_are_recorded_not_rejected(self):
        self.assertEqual(self.reranker_errors("extra-config", lambda r: r["config"].update(batching="one")), [])

    def test_device_kind_and_physical_device_have_one_owner_each(self):
        manifest = final(self.fx, "no-accelerator")
        manifest["environment"]["hardware"]["accelerator"] = None
        self.assertRule(self.errors(manifest), "RM7", "requires environment.hardware.accelerator")
        manifest = final(self.fx, "cpu-reranker")
        manifest["environment"]["hardware"]["accelerator"] = None
        manifest["retrieval"]["reranker"]["config"]["device"] = "cpu"
        self.assertEqual(self.errors(manifest), [])
        # The accelerator name is never part of the reranker config.
        self.assertNotIn("accelerator", RERANKER["config"])

    def test_the_spec_does_not_pin_a_model(self):
        # Another reranker is structurally valid; only the protocol rejects it.
        other = final(self.fx, "other-model")
        other["retrieval"]["reranker"].update(model="org/another", revision="f" * 40)
        self.assertEqual(self.errors(other), [])
        self.assertNotEqual("org/another", final_integrity.FROZEN_RERANKER["model"])


class SeriesV03Test(V03Base):
    """RM6 for the final stage: variation is the method only; one run per method."""

    def collection(self, *manifests):
        return self.collection_errors(*manifests)

    def triple(self, tag):
        return [final(self.fx, f"{tag}-d", "DENSE"), final(self.fx, f"{tag}-h", "HYBRID"),
                final(self.fx, f"{tag}-r", "HYBRID_RERANK")]

    def test_a_clean_triple_is_one_series(self):
        self.assertEqual([e for e in self.collection(*self.triple("ok")) if "P2 result integrity" not in e], [])

    def test_embedding_drift(self):
        dense, hybrid, rerank = self.triple("emb")
        rerank["candidate"]["embedding"]["version"] = "d" * 40
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final embedding candidate")

    def test_chunking_drift(self):
        dense, hybrid, rerank = self.triple("chunk")
        hybrid["controls"]["chunking"] = component("C0", size=400)
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final C0 chunking configuration")

    def test_a_new_c0_implementation_identity_is_a_different_series(self):
        # Same control_id and same config, different implementation version (e.g. another
        # git blob of the chunker): the runs are not comparable, so they cannot share a series.
        dense, hybrid, rerank = self.triple("c0id")
        hybrid["controls"]["chunking"]["version"] = "git-blob:" + "e" * 40
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final C0 chunking configuration")
        dense, hybrid, rerank = self.triple("c0impl")
        rerank["controls"]["chunking"]["implementation"] = "fixture.other_chunker"
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final C0 chunking configuration")

    def test_hybrid_stage_drift_between_the_two_hybrid_runs(self):
        dense, hybrid, rerank = self.triple("stage")
        rerank["retrieval"]["fusion"] = dict(FUSION, fusion_id="rrf-k=20", config=dict(k=20))
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final hybrid configuration")
        dense, hybrid, rerank = self.triple("depth")
        rerank["retrieval"]["candidate_depth"] = 50
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "P2 final hybrid configuration")

    def test_dense_is_not_held_to_the_hybrid_stages(self):
        dense, hybrid, rerank = self.triple("dense-free")
        self.assertFalse(any("hybrid configuration" in e for e in self.collection(dense, hybrid, rerank)))

    def test_k_drift(self):
        dense, hybrid, rerank = self.triple("k")
        rerank["retrieval"]["k_max"] = 9
        self.assertRule(self.collection(dense, hybrid, rerank), "RM6", "K_max")

    def test_a_method_recorded_twice_is_refused(self):
        dense, hybrid, rerank = self.triple("dup")
        again = final(self.fx, "dup-r2", "HYBRID_RERANK")
        self.assertRule(self.collection(dense, hybrid, rerank, again), "RM6",
                        "method HYBRID_RERANK is recorded by more than one run")

    def test_a_different_series_may_hold_a_different_hybrid_configuration(self):
        other = final(self.fx, "other-series", "HYBRID")
        other["benchmark_series_id"] = "series-other"
        other["retrieval"]["candidate_depth"] = 50
        dense, hybrid, rerank = self.triple("alone")
        self.assertFalse(any("series-other" in e for e in self.collection(dense, hybrid, rerank, other)))


class EmitterV03Test(unittest.TestCase):
    def test_the_v02_emitter_is_still_the_m44_emitter(self):
        self.assertEqual(pm.rm.V02, "run-manifest-v0.2")
        self.assertEqual(final_integrity.MANIFEST_SCHEMA, "run-manifest-v0.3")
        self.assertEqual(rm.V03, final_integrity.MANIFEST_SCHEMA)


if __name__ == "__main__":
    unittest.main()
