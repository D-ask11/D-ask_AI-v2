"""Run Manifest RM1-RM12 contract tests on a synthetic repository root.

Fixture values describe schema shape only; they are not technology choices or
benchmark results. The last test class checks the committed manifests against
their unmodified result artifacts.
"""
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

try:
    import yaml

    from scripts import phase2_final_integrity as final_integrity
    from scripts import phase2_integrity as integrity
    from scripts import run_manifest as rm
except ImportError as exc:
    raise unittest.SkipTest(f"requires requirements-evaluation.txt: {exc}") from exc

REPO = Path(__file__).resolve().parents[1]
DOCUMENTS = ("doc-a", "doc-b", "doc-c")
GOLDEN = [
    dict(id="q-1", evidence_groups=[dict(items=[dict(document_id="doc-a")])]),
    dict(id="q-2", evidence_groups=[dict(items=[dict(document_id="doc-b")]),
                                    dict(items=[dict(document_id="doc-c")])]),
    dict(id="q-3", evidence_groups=[]),
]
HASH0 = "0" * 64


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def component(control_id, **config):
    return dict(control_id=control_id, implementation=f"fixture.{control_id.lower()}",
                version="1", config=config)


class Fixture:
    def __init__(self, root):
        self.root = root
        self.write("docs/plan.md", "# Plan\n\n```\nStatus: DRAFT (v0.1)\n```\n")
        self.write("corpus/corpus-scope.yaml", "corpus_version: corpus-x\n")
        self.write("corpus/manifest.jsonl", "".join(
            json.dumps(dict(document_id=d)) + "\n" for d in DOCUMENTS))
        self.write("golden/golden.jsonl", "".join(json.dumps(i) + "\n" for i in GOLDEN))
        self.write("golden/golden-copy.jsonl", "".join(json.dumps(i) + "\n" for i in GOLDEN) + "\n")
        self.write("deps.lock", "fixture==1\n")

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def git_blob(self, _root, _revision, relative):
        """Synthetic tests supply their declared lock bytes without requiring Git."""
        path = self.root / relative
        if not path.is_file():
            raise rm.ManifestError(f"dependency lock does not exist at source revision: {relative}")
        return path.read_bytes()

    def result(self, name, payload=None):
        path = self.write(f"evaluation/results/{name}.json",
                          json.dumps(payload if payload is not None else dict(name=name)))
        return f"evaluation/results/{name}.json", sha(path)

    def stage2(self, run_id, *, stage="STAGE_2", chunking=None):
        result_path, result_sha = self.result(run_id)
        return dict(
            schema_version="run-manifest-v0.1", run_id=run_id, benchmark_series_id="series-a",
            stage=stage, status="COMPLETED",
            inputs=dict(benchmark_plan_version="v0.1", benchmark_plan_path="docs/plan.md",
                        benchmark_plan_sha256=sha(self.root / "docs/plan.md"),
                        corpus_version="corpus-x", corpus_manifest_path="corpus/manifest.jsonl",
                        corpus_manifest_sha256=sha(self.root / "corpus/manifest.jsonl"),
                        golden_dataset_version="golden-x", golden_dataset_path="golden/golden.jsonl",
                        golden_dataset_sha256=sha(self.root / "golden/golden.jsonl")),
            controls=dict(parser=component("P0", mode="text"),
                          chunking=chunking or component("C0", size=800),
                          search_store=component("S0", similarity="cosine")),
            candidate=dict(embedding=dict(candidate_id=f"model-{run_id}", provider="local",
                                          model=f"org/model-{run_id}", version="a" * 40,
                                          config=dict(pooling="cls"))),
            retrieval=dict(method="DENSE", k_values=[1, 3, 5], k_max=7),
            environment=dict(
                source_revision="b" * 40, working_tree_dirty=False,
                dirty_patch_path=None, dirty_patch_sha256=None,
                hardware=dict(cpu="cpu-x", accelerator=None, memory_bytes=1024),
                runtime=dict(os="os-x", language="Python", language_version="3.12.0",
                             dependency_lock_path="deps.lock",
                             dependency_lock_sha256=sha(self.root / "deps.lock"))),
            evaluation=dict(
                eligible_item_count=2, eligible_item_ids=["q-1", "q-2"],
                excluded_items=[dict(item_id="q-3", reason_code="UNANSWERABLE",
                                     blocking_document_ids=[], detail=None)],
                document_eligibility=[dict(document_id=d, eligible=True, reason_code=None, detail=None)
                                      for d in DOCUMENTS]),
            artifacts=dict(result_path=result_path, result_sha256=result_sha),
            metadata=dict(created_at="2026-01-01T00:00:00Z", deviations=[]))

    def stage1(self, run_id, verdict="PASS", sample_sha=HASH0, status="COMPLETED"):
        """Stage 1 run whose result artifact carries `verdict` (None: no result file)."""
        manifest = self.stage2(run_id)
        (self.root / manifest["artifacts"]["result_path"]).unlink()
        result_path, result_sha = f"evaluation/results/{run_id}.json", None
        if verdict is not None:
            result_path, result_sha = self.result(run_id, dict(
                stage="STAGE_1", status=verdict, run=run_id,
                sample=dict(sample_id="s", path="s.json", sha256=sample_sha)))
        if status not in ("COMPLETED", "FAILED"):
            result_sha = None  # §4.6: a PLANNED/RUNNING run only reserves its result path
        manifest.update(stage="STAGE_1", status=status, controls=None, retrieval=None, evaluation=None,
                        artifacts=dict(result_path=result_path, result_sha256=result_sha))
        return manifest

    def failure_log(self, manifest, text):
        """§10: a FAILED run references its failure log like a result artifact."""
        name = f"evaluation/results/{manifest['run_id']}.log"
        manifest["status"] = "FAILED"
        manifest["artifacts"] = dict(result_path=name, result_sha256=sha(self.write(name, text)))
        return manifest

    def save(self, manifest, directory="evaluation/manifests", name=None):
        path = self.root / directory / (name or f"run-{manifest['run_id']}.yaml")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
        return path


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.fx = Fixture(Path(self.tmp.name))

    def manifest_errors(self, manifest, **save):
        return rm.validate_manifest(
            self.fx.save(manifest, **save), root=self.fx.root,
            git_blob_reader=self.fx.git_blob,
        )

    def collection_errors(self, *manifests):
        paths = [self.fx.save(m, directory=f"evaluation/manifests/{i}") for i, m in enumerate(manifests)]
        return rm.validate_collection(paths, root=self.fx.root)

    def assertRule(self, errors, rule, fragment=""):
        matching = [e for e in errors if e.startswith(f"{rule}:") and fragment in e]
        self.assertTrue(matching, f"expected {rule} containing {fragment!r}; got {errors}")


class HistoricalDependencyLockTest(unittest.TestCase):
    """RM11/RM12 resolve clean terminal locks from the recorded Git revision."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.fx = Fixture(self.root)
        self.git("init", "-q")
        self.git("add", "deps.lock")
        self.git(
            "-c", "user.name=Run Manifest Test", "-c", "user.email=test@example.invalid",
            "commit", "-q", "-m", "historical lock",
        )
        self.revision = self.git("rev-parse", "HEAD").stdout.decode().strip()

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", str(self.root), *args],
            capture_output=True, check=True,
        )

    def manifest(self, run_id="historical-lock"):
        manifest = self.fx.stage2(run_id)
        manifest["environment"]["source_revision"] = self.revision
        return manifest

    def errors(self, manifest):
        return rm.validate_manifest(self.fx.save(manifest), root=self.root)

    def test_historical_blob_passes_after_current_lock_changes(self):
        manifest = self.manifest()
        self.fx.write("deps.lock", "current==2\n")
        self.assertEqual(self.errors(manifest), [])

    def test_historical_blob_hash_mismatch_fails(self):
        manifest = self.manifest()
        manifest["environment"]["runtime"]["dependency_lock_sha256"] = HASH0
        self.assertRule(self.errors(manifest), "RM11", "dependency lock SHA-256 mismatch")

    def test_malformed_dependency_lock_hash_fails_schema_closed(self):
        manifest = self.manifest()
        manifest["environment"]["runtime"]["dependency_lock_sha256"] = "not-a-sha256"
        self.assertRule(self.errors(manifest), "RM1", "dependency_lock_sha256")

    def test_missing_source_revision_fails_schema_closed(self):
        manifest = self.manifest()
        del manifest["environment"]["source_revision"]
        self.assertRule(self.errors(manifest), "RM1", "source_revision")

    def test_unavailable_source_revision_fails_closed(self):
        manifest = self.manifest()
        manifest["environment"]["source_revision"] = "f" * 40
        self.assertRule(self.errors(manifest), "RM11", "source revision unavailable")

    def test_git_lookup_failure_is_a_validation_error(self):
        manifest = self.manifest()

        def failed_lookup(_root, _revision, _path):
            raise rm.ManifestError("Git lookup failed")

        errors = rm.validate_manifest(
            self.fx.save(manifest), root=self.root, git_blob_reader=failed_lookup
        )
        self.assertRule(errors, "RM11", "Git lookup failed")

    def test_lock_missing_at_source_revision_fails_closed(self):
        manifest = self.manifest()
        current = self.fx.write("later.lock", "later==1\n")
        manifest["environment"]["runtime"].update(
            dependency_lock_path="later.lock", dependency_lock_sha256=sha(current)
        )
        self.assertRule(self.errors(manifest), "RM11", "does not exist at source revision")

    def test_dirty_historical_lock_reconstruction_is_unsupported(self):
        manifest = self.manifest()
        patch = self.fx.write("evaluation/results/dirty.patch", "diff --git a/deps.lock b/deps.lock\n")
        manifest["environment"].update(
            working_tree_dirty=True,
            dirty_patch_path="evaluation/results/dirty.patch",
            dirty_patch_sha256=sha(patch),
        )
        self.assertRule(self.errors(manifest), "RM11", "dirty historical reconstruction")

    def test_rm12_scans_historical_lock_not_current_lock(self):
        self.fx.write("deps.lock", "OPENAI_API_KEY=abcdefgh12345678\n")
        self.git("add", "deps.lock")
        self.git(
            "-c", "user.name=Run Manifest Test", "-c", "user.email=test@example.invalid",
            "commit", "-q", "-m", "historical secret",
        )
        revision = self.git("rev-parse", "HEAD").stdout.decode().strip()
        manifest = self.manifest()
        manifest["environment"]["source_revision"] = revision
        manifest["environment"]["runtime"]["dependency_lock_sha256"] = sha(
            self.root / "deps.lock"
        )
        self.fx.write("deps.lock", "current==safe\n")
        self.assertRule(self.errors(manifest), "RM12", "dependency lock")

    def assertRule(self, errors, rule, fragment=""):
        matching = [e for e in errors if e.startswith(f"{rule}:") and fragment in e]
        self.assertTrue(matching, f"expected {rule} containing {fragment!r}; got {errors}")


class ManifestScopeTest(Base):
    def test_valid_stage2_stage3_and_stage1(self):
        self.assertEqual(self.manifest_errors(self.fx.stage2("run-a")), [])
        self.assertEqual(self.manifest_errors(
            self.fx.stage2("run-b", stage="STAGE_3", chunking=component("C1", size=400))), [])
        self.assertEqual(self.manifest_errors(self.fx.stage1("run-c")), [])

    def test_rm1_unknown_field_duplicate_key_and_timestamp(self):
        manifest = self.fx.stage2("run-a")
        manifest["extra"] = 1
        self.assertRule(self.manifest_errors(manifest), "RM1", "extra")
        path = self.fx.save(self.fx.stage2("run-b"))
        path.write_text(path.read_text() + "stage: STAGE_2\n")
        self.assertRule(rm.validate_manifest(path, root=self.fx.root), "RM1", "duplicate YAML key")
        manifest = self.fx.stage2("run-c")
        manifest["metadata"]["created_at"] = "2026-01-01 00:00:00"
        self.assertRule(self.manifest_errors(manifest), "RM1", "created_at")

    def test_rm1_dirty_patch_conditions(self):
        manifest = self.fx.stage2("run-a")
        manifest["environment"]["working_tree_dirty"] = True
        self.assertRule(self.manifest_errors(manifest), "RM1", "dirty_patch")

    def test_rm2_filename_and_location(self):
        manifest = self.fx.stage2("run-a")
        self.assertRule(self.manifest_errors(manifest, name="run-other.yaml"), "RM2", "filename")
        self.assertRule(self.manifest_errors(manifest, directory="elsewhere"), "RM2", "evaluation/manifests")

    def test_rm3_stage2_controls_and_required_sections(self):
        manifest = self.fx.stage2("run-a", chunking=component("C1", size=400))
        self.assertRule(self.manifest_errors(manifest), "RM3", "chunking.control_id = C0")
        manifest = self.fx.stage2("run-b", stage="STAGE_3")
        manifest["evaluation"] = None
        self.assertRule(self.manifest_errors(manifest), "RM3", "requires evaluation")
        manifest = self.fx.stage2("run-c")
        manifest["artifacts"]["result_sha256"] = None
        self.assertRule(self.manifest_errors(manifest), "RM3", "result_sha256")

    def test_rm3_stage1_verdict_and_status_axes(self):
        manifest = self.fx.stage1("run-a", verdict="BLOCKED")
        self.assertRule(self.manifest_errors(manifest), "RM3", "PASS or FAIL")
        manifest = self.fx.stage1("run-b", verdict="FAIL")
        self.assertEqual(self.manifest_errors(manifest), [])  # candidate FAIL is a COMPLETED run
        manifest = self.fx.stage1("run-c", verdict="PASS")
        manifest["status"] = "FAILED"
        self.assertRule(self.manifest_errors(manifest), "RM3", "must not reference a candidate verdict")

    def test_rm4_corpus_and_golden_hash_mismatch(self):
        for field in ("corpus_manifest_sha256", "golden_dataset_sha256", "benchmark_plan_sha256"):
            manifest = self.fx.stage2("run-a")
            manifest["inputs"][field] = HASH0
            self.assertRule(self.manifest_errors(manifest), "RM4", "SHA-256 mismatch")

    def test_rm4_versions_bundles_and_paths(self):
        manifest = self.fx.stage2("run-a")
        manifest["inputs"]["corpus_version"] = "corpus-y"
        self.assertRule(self.manifest_errors(manifest), "RM4", "corpus-scope.yaml")
        manifest = self.fx.stage2("run-b")
        manifest["inputs"]["benchmark_plan_version"] = "v0.2"
        self.assertRule(self.manifest_errors(manifest), "RM4", "declared version")
        manifest = self.fx.stage2("run-c")
        manifest["inputs"]["golden_dataset_version"] = None
        self.assertRule(self.manifest_errors(manifest), "RM4", "all null or all non-null")
        manifest = self.fx.stage2("run-d")
        manifest["inputs"]["golden_dataset_path"] = "../golden/golden.jsonl"
        self.assertRule(self.manifest_errors(manifest), "RM4", "repository-relative")
        manifest = self.fx.stage2("run-e")
        for key in ("corpus_version", "corpus_manifest_path", "corpus_manifest_sha256"):
            manifest["inputs"][key] = None
        self.assertRule(self.manifest_errors(manifest), "RM4", "requires non-null corpus")

    def test_rm5_label_only_and_moving_revision(self):
        manifest = self.fx.stage2("run-a")
        manifest["controls"]["parser"] = dict(control_id="P0")
        self.assertRule(self.manifest_errors(manifest), "RM5", "controls/parser")
        manifest = self.fx.stage2("run-b")
        manifest["candidate"]["embedding"]["version"] = "latest"
        self.assertRule(self.manifest_errors(manifest), "RM5", "moving alias")

    def test_rm7_k_values_and_deviation(self):
        manifest = self.fx.stage2("run-a")
        manifest["retrieval"]["k_values"] = [3, 1]
        self.assertRule(self.manifest_errors(manifest), "RM7", "strictly increasing")
        manifest = self.fx.stage2("run-b")
        manifest["retrieval"]["k_max"] = 3
        self.assertRule(self.manifest_errors(manifest), "RM7", "k_max")
        manifest = self.fx.stage2("run-c")
        manifest["retrieval"]["k_values"] = [1, 3]
        self.assertRule(self.manifest_errors(manifest), "RM7", "deviations")
        manifest["metadata"]["deviations"] = [dict(field="retrieval.k_values", reason="fixture")]
        self.assertEqual(self.manifest_errors(manifest), [])

    def test_rm8_incomplete_document_eligibility(self):
        manifest = self.fx.stage2("run-a")
        manifest["evaluation"]["document_eligibility"].pop()
        self.assertRule(self.manifest_errors(manifest), "RM8", "missing=['doc-c']")
        manifest = self.fx.stage2("run-b")
        rows = manifest["evaluation"]["document_eligibility"]
        rows.append(copy.deepcopy(rows[0]))
        self.assertRule(self.manifest_errors(manifest), "RM8", "more than once")
        manifest = self.fx.stage2("run-c")
        manifest["evaluation"]["document_eligibility"][0]["eligible"] = False
        self.assertRule(self.manifest_errors(manifest), "RM8", "requires reason_code")

    def test_rm9_invalid_item_partition(self):
        manifest = self.fx.stage2("run-a")
        manifest["evaluation"]["eligible_item_ids"] = ["q-1"]
        manifest["evaluation"]["eligible_item_count"] = 1
        self.assertRule(self.manifest_errors(manifest), "RM9", "missing=['q-2']")
        manifest = self.fx.stage2("run-b")
        manifest["evaluation"]["eligible_item_count"] = 3
        self.assertRule(self.manifest_errors(manifest), "RM9", "eligible_item_count")
        manifest = self.fx.stage2("run-c")
        manifest["evaluation"]["excluded_items"].append(dict(
            item_id="q-1", reason_code="UNANSWERABLE", blocking_document_ids=[], detail=None))
        self.assertRule(self.manifest_errors(manifest), "RM9", "more than once")

    def test_rm10_exclusion_semantics(self):
        manifest = self.fx.stage2("run-a")
        evaluation = manifest["evaluation"]
        evaluation["eligible_item_ids"].append("q-3")
        evaluation["eligible_item_count"] = 3
        evaluation["excluded_items"] = []
        self.assertRule(self.manifest_errors(manifest), "RM10", "q-3")
        # doc-a ineligible: q-1 has no eligible group; q-2 keeps one via doc-b/doc-c.
        manifest = self.fx.stage2("run-b")
        evaluation = manifest["evaluation"]
        evaluation["document_eligibility"][0].update(eligible=False, reason_code="PARSE_FAILED")
        self.assertRule(self.manifest_errors(manifest), "RM10", "q-1")
        evaluation["eligible_item_ids"], evaluation["eligible_item_count"] = ["q-2"], 1
        evaluation["excluded_items"].append(dict(item_id="q-1", reason_code="NO_ELIGIBLE_EVIDENCE_GROUP",
                                                 blocking_document_ids=["doc-a"], detail=None))
        self.assertEqual(self.manifest_errors(manifest), [])
        evaluation["excluded_items"][-1]["blocking_document_ids"] = ["doc-b"]
        self.assertRule(self.manifest_errors(manifest), "RM10", "blocking")

    def test_rm11_result_hash_mismatch_and_location(self):
        manifest = self.fx.stage2("run-a")
        manifest["artifacts"]["result_sha256"] = HASH0
        self.assertRule(self.manifest_errors(manifest), "RM11", "result artifact SHA-256 mismatch")
        manifest = self.fx.stage2("run-b")
        outside = self.fx.write("other/run-b.json", "{}")
        manifest["artifacts"].update(result_path="other/run-b.json", result_sha256=sha(outside))
        self.assertRule(self.manifest_errors(manifest), "RM11", "evaluation/results")
        manifest = self.fx.stage2("run-c")
        manifest["environment"]["runtime"]["dependency_lock_sha256"] = HASH0
        self.assertRule(self.manifest_errors(manifest), "RM11", "dependency lock")

    def test_rm12_secret_prohibition(self):
        manifest = self.fx.stage2("run-a")
        manifest["candidate"]["embedding"]["config"]["api_key"] = "value"
        self.assertRule(self.manifest_errors(manifest), "RM12", "api_key")
        manifest = self.fx.stage2("run-b")
        manifest["candidate"]["embedding"]["config"]["note"] = "hf_" + "x" * 34
        self.assertRule(self.manifest_errors(manifest), "RM12", "credential-shaped")
        manifest = self.fx.stage2("run-c")
        path, digest = self.fx.result("run-c", dict(token="hf_" + "y" * 34))
        manifest["artifacts"].update(result_path=path, result_sha256=digest)
        self.assertRule(self.manifest_errors(manifest), "RM12", "result artifact")


class Stage1StatusAxesTest(Base):
    """RM3 / §5.1 table, both directions: verdict -> status and status -> verdict."""

    def test_terminal_verdict_requires_completed(self):
        for verdict in ("PASS", "FAIL"):
            for status in ("PLANNED", "RUNNING"):
                with self.subTest(verdict=verdict, status=status):
                    manifest = self.fx.stage1(f"run-{verdict}-{status}".lower(), verdict, status=status)
                    self.assertRule(self.manifest_errors(manifest), "RM3", "requires status=COMPLETED")

    def test_completed_with_terminal_verdict_is_accepted(self):
        for verdict in ("PASS", "FAIL"):
            with self.subTest(verdict=verdict):
                self.assertEqual(self.manifest_errors(self.fx.stage1(f"run-{verdict}".lower(), verdict)), [])

    def test_completed_requires_a_terminal_verdict(self):
        self.assertRule(self.manifest_errors(self.fx.stage1("run-a", "BLOCKED")), "RM3", "PASS or FAIL")
        manifest = self.fx.failure_log(self.fx.stage1("run-b"), "stage 1 runner crashed\n")
        manifest["status"] = "COMPLETED"
        self.assertRule(self.manifest_errors(manifest), "RM3", "PASS or FAIL")

    def test_blocked_is_planned_or_running(self):
        for status in ("PLANNED", "RUNNING"):
            with self.subTest(status=status):
                manifest = self.fx.stage1(f"run-{status}".lower(), "BLOCKED", status=status)
                self.assertEqual(self.manifest_errors(manifest), [])

    def test_not_started_reservation_has_no_verdict(self):
        for status in ("PLANNED", "RUNNING"):
            with self.subTest(status=status):
                manifest = self.fx.stage1(f"run-{status}".lower(), None, status=status)
                self.assertEqual(self.manifest_errors(manifest), [])

    def test_failed_references_a_failure_log_without_verdict(self):
        manifest = self.fx.failure_log(self.fx.stage1("run-a"), "Traceback: CUDA unavailable\n")
        self.assertEqual(self.manifest_errors(manifest), [])
        for verdict in ("PASS", "FAIL", "BLOCKED"):
            with self.subTest(verdict=verdict):
                manifest = self.fx.stage1(f"run-{verdict}".lower(), verdict)
                manifest["status"] = "FAILED"
                self.assertRule(self.manifest_errors(manifest), "RM3", "must not reference a candidate verdict")


class ComponentVersionTest(Base):
    """RM5 / §4.3-§4.4: every component version is immutable, never a moving alias."""

    def test_moving_alias_rejected_for_every_component(self):
        for label in ("parser", "chunking", "search_store", "embedding"):
            for alias in ("latest", "main", "master", "HEAD"):
                with self.subTest(component=label, alias=alias):
                    manifest = self.fx.stage2(f"run-{label}-{alias}".lower().replace("_", "-"))
                    target = (manifest["candidate"]["embedding"] if label == "embedding"
                              else manifest["controls"][label])
                    target["version"] = alias
                    self.assertRule(self.manifest_errors(manifest), "RM5", "moving alias")

    def test_moving_revision_inside_config_rejected(self):
        manifest = self.fx.stage2("run-a")
        manifest["candidate"]["embedding"]["config"]["revision"] = "main"
        self.assertRule(self.manifest_errors(manifest), "RM5", "revision")
        manifest = self.fx.stage2("run-b")
        manifest["controls"]["parser"]["config"]["tool_version"] = "latest"
        self.assertRule(self.manifest_errors(manifest), "RM5", "tool_version")

    def test_immutable_versions_accepted(self):
        for version in ("1", "0.1b15", "22.02.0", "git-blob:" + "c" * 40, "d" * 40):
            with self.subTest(version=version):
                manifest = self.fx.stage2("run-a")
                manifest["controls"]["search_store"]["version"] = version
                manifest["controls"]["parser"]["config"]["version"] = version
                self.assertEqual(self.manifest_errors(manifest), [])


class ArtifactPathTest(Base):
    """RM11 / §4.6 / §10: repository-relative result paths regardless of status."""

    def planned(self, run_id, result_path):
        manifest = self.fx.stage2(run_id)
        manifest["status"] = "PLANNED"
        manifest["artifacts"] = dict(result_path=result_path, result_sha256=None)
        return manifest

    def test_absolute_or_escaping_path_rejected_while_planned(self):
        for value in ("/tmp/out.json", "evaluation/results/../../out.json", "../out.json"):
            with self.subTest(path=value):
                self.assertRule(self.manifest_errors(self.planned("run-a", value)), "RM11", "result artifact")

    def test_reservation_outside_results_directory_rejected(self):
        self.assertRule(self.manifest_errors(self.planned("run-a", "other/out.json")),
                        "RM11", "evaluation/results")

    def test_reservation_inside_results_directory_accepted(self):
        self.assertEqual(self.manifest_errors(self.planned("run-a", "evaluation/results/not-yet.json")), [])

    def test_failed_run_log_must_match_its_hash(self):
        manifest = self.fx.failure_log(self.fx.stage2("run-a"), "runner stopped\n")
        self.assertEqual(self.manifest_errors(manifest), [])
        manifest["artifacts"]["result_sha256"] = HASH0
        self.assertRule(self.manifest_errors(manifest), "RM11", "SHA-256 mismatch")


class SecretFormatTest(Base):
    """RM12 applies to every referenced artifact, structured or not."""

    def with_log(self, text):
        return self.fx.failure_log(self.fx.stage2("run-a"), text)

    def test_credential_in_non_json_failure_log_rejected(self):
        for text in ("request failed with key sk-" + "a" * 32 + "\n",
                     "OPENAI_API_KEY=abcd1234efgh5678\n",
                     "db password: hunter2hunter2\n",
                     "client_secret = 9f8e7d6c5b4a\n",
                     "Authorization: Bearer " + "t" * 24 + "\n"):
            with self.subTest(text=text):
                self.assertRule(self.manifest_errors(self.with_log(text)), "RM12", "result artifact")

    def test_benign_token_vocabulary_in_log_accepted(self):
        log = ("token_count=512\ntokenizer: kanana\nmax tokens: 8192\n"
               "password: null\nsecret=***\npad_token=<pad>\n")
        self.assertEqual(self.manifest_errors(self.with_log(log)), [])

    def test_structured_credential_keys_rejected(self):
        for key in ("apiToken", "api_token", "password", "dbPassword", "client-secret", "accessToken"):
            with self.subTest(key=key):
                manifest = self.fx.stage2("run-a")
                manifest["candidate"]["embedding"]["config"][key] = "value-1234"
                self.assertRule(self.manifest_errors(manifest), "RM12", "credential key")

    def test_benign_token_fields_accepted(self):
        manifest = self.fx.stage2("run-a")
        manifest["candidate"]["embedding"]["config"].update(
            token="안녕", token_count=512, tokenizer="kanana", eos_token="</s>",
            add_special_tokens=True, use_auth_token=False, max_tokens=8192)
        path, digest = self.fx.result("run-a", dict(token_guard="PASS", tokenizer_preflight="ok",
                                                    token_count=3))
        manifest["artifacts"].update(result_path=path, result_sha256=digest)
        self.assertEqual(self.manifest_errors(manifest), [])

    def test_yaml_artifact_is_scanned_key_aware(self):
        manifest = self.fx.stage2("run-a")
        name = "evaluation/results/run-a.yaml"
        digest = sha(self.fx.write(name, "notes: fine\nauth:\n  apiToken: abc123def456\n"))
        manifest["artifacts"].update(result_path=name, result_sha256=digest)
        self.assertRule(self.manifest_errors(manifest), "RM12", "apiToken")


class CollectionScopeTest(Base):
    def test_valid_series_allows_stage3_chunking_variation(self):
        runs = [self.fx.stage2("s2-a"), self.fx.stage2("s2-b"),
                self.fx.stage2("s3-a", stage="STAGE_3"),
                self.fx.stage2("s3-b", stage="STAGE_3", chunking=component("C1", size=400)),
                self.fx.stage2("s3-c", stage="STAGE_3", chunking=component("C2", size=800, overlap=100)),
                self.fx.stage1("s1-a"), self.fx.stage1("s1-b")]
        self.assertEqual(self.collection_errors(*runs), [])

    def test_duplicate_run_id(self):
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), self.fx.stage2("run-a")),
                        "RM2", "run-a")

    def test_same_result_path_shared_by_two_runs_is_rejected(self):
        first, second = self.fx.stage2("run-a"), self.fx.stage2("run-b")
        second["artifacts"] = copy.deepcopy(first["artifacts"])
        self.assertRule(self.collection_errors(first, second), "RM11", "shared")

    def test_identical_bytes_at_different_paths_are_not_sharing(self):
        # §10 forbids several run_ids sharing one artifact; it defines no digest-uniqueness rule.
        first, second = self.fx.stage2("run-a"), self.fx.stage2("run-b")
        copied = self.fx.write("evaluation/results/run-b.json",
                               (self.fx.root / first["artifacts"]["result_path"]).read_text())
        second["artifacts"].update(result_path="evaluation/results/run-b.json", result_sha256=sha(copied))
        self.assertEqual(second["artifacts"]["result_sha256"], first["artifacts"]["result_sha256"])
        self.assertEqual(self.collection_errors(first, second), [])

    def test_frozen_p0_mismatch(self):
        other = self.fx.stage2("run-b", stage="STAGE_3")
        other["controls"]["parser"]["config"]["mode"] = "layout"
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other), "RM6", "P0")

    def test_frozen_s0_mismatch(self):
        other = self.fx.stage2("run-b")
        other["controls"]["search_store"]["version"] = "2"
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other), "RM6", "S0")

    def test_k_and_k_max_mismatch(self):
        other = self.fx.stage2("run-b", stage="STAGE_3")
        other["retrieval"]["k_values"] = [1, 3]
        other["metadata"]["deviations"] = [dict(field="retrieval.k_values", reason="fixture")]
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other), "RM6", "K set")
        other = self.fx.stage2("run-c", stage="STAGE_3")
        other["retrieval"]["k_max"] = 5
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other), "RM6", "K_max")

    def test_corpus_and_golden_identity_mismatch(self):
        other = self.fx.stage2("run-b", stage="STAGE_3")
        other["inputs"].update(golden_dataset_path="golden/golden-copy.jsonl",
                               golden_dataset_sha256=sha(self.fx.root / "golden/golden-copy.jsonl"))
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other),
                        "RM6", "golden dataset identity")
        other = self.fx.stage2("run-c")
        other["inputs"]["corpus_manifest_sha256"] = HASH0
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other), "RM6", "corpus identity")

    def test_stage2_c0_mismatch(self):
        other = self.fx.stage2("run-b", chunking=component("C0", size=400))
        self.assertRule(self.collection_errors(self.fx.stage2("run-a"), other),
                        "RM6", "Stage 2 C0 chunking")

    def test_hardware_runtime_differences_do_not_split_a_series(self):
        # Plan §5.3: such runs may share a series; only latency/throughput comparison is limited.
        mutations = {
            "python": lambda e: e["runtime"].update(language_version="3.10.0"),
            "accelerator": lambda e: e["hardware"].update(accelerator="gpu-y"),
            "cpu": lambda e: e["hardware"].update(cpu="cpu-y"),
            "os": lambda e: e["runtime"].update(os="os-y"),
            "memory": lambda e: e["hardware"].update(memory_bytes=2048),
            "lock": lambda e: e["runtime"].update(dependency_lock_path="deps-b.lock",
                                                  dependency_lock_sha256=sha(self.fx.write("deps-b.lock", "b\n"))),
        }
        for stage in ("STAGE_2", "STAGE_3"):
            for name, mutate in mutations.items():
                with self.subTest(stage=stage, field=name):
                    other = self.fx.stage2(f"run-{name}-{stage[-1]}", stage=stage)
                    mutate(other["environment"])
                    self.assertEqual(self.collection_errors(self.fx.stage2("run-a"), other), [])

    def test_stage1_sample_mismatch(self):
        runs = [self.fx.stage1("s1-a"), self.fx.stage1("s1-b", sample_sha="1" * 64)]
        self.assertRule(self.collection_errors(*runs), "RM6", "Stage 1 frozen sample")

    def test_separate_series_are_not_compared(self):
        other = self.fx.stage2("run-b")
        other["benchmark_series_id"] = "series-b"
        other["controls"]["search_store"]["version"] = "2"
        self.assertEqual(self.collection_errors(self.fx.stage2("run-a"), other), [])


SPARSE = dict(scoring_id="bm25-lucene-idf-k1=1.2-b=0.75+tok-v1", tokenizer_id="tok-v1",
              implementation="fixture.bm25", version="1", config=dict(k1=1.2, b=0.75))
FUSION = dict(fusion_id="rrf-k=60", implementation="fixture.rrf", version="1", config=dict(k=60))


def p2_result(manifest):
    """A sealed P2 result artifact that `manifest` mirrors (Spec §10.2)."""
    inputs, env = manifest["inputs"], manifest["environment"]
    hardware, runtime = env["hardware"], env["runtime"]
    evaluation = manifest["evaluation"]
    return integrity.seal_run(dict(
        schema_version=integrity.RUN_SCHEMA, kind=integrity.RUN_KIND, run_class="CANONICAL",
        run_id=manifest["run_id"], stage=manifest["stage"], method=manifest["retrieval"]["method"],
        computation=dict(
            protocol=dict(path=inputs["benchmark_plan_path"], sha256=inputs["benchmark_plan_sha256"],
                          version=inputs["benchmark_plan_version"]),
            inputs=dict(corpus=dict(path=inputs["corpus_manifest_path"], sha256=inputs["corpus_manifest_sha256"],
                                    version=inputs["corpus_version"]),
                        golden=dict(path=inputs["golden_dataset_path"], sha256=inputs["golden_dataset_sha256"],
                                    version=inputs["golden_dataset_version"])),
            benchmark_series_id=manifest["benchmark_series_id"], controls=manifest["controls"],
            candidate=manifest["candidate"]["embedding"], retrieval=manifest["retrieval"],
            evaluation=dict(evaluable_item_count=evaluation["eligible_item_count"],
                            evaluable_item_ids=evaluation["eligible_item_ids"],
                            excluded_items=evaluation["excluded_items"],
                            document_eligibility=evaluation["document_eligibility"])),
        environment=dict(cpu=hardware["cpu"], accelerator=hardware["accelerator"],
                         memory_total_bytes=hardware["memory_bytes"], os=runtime["os"],
                         python=runtime["language_version"],
                         dependency_lock=dict(path=runtime["dependency_lock_path"],
                                              sha256=runtime["dependency_lock_sha256"])),
        provenance=dict(source_revision=env["source_revision"], working_tree_dirty=env["working_tree_dirty"])))


def phase2(fx, label, method="HYBRID", **retrieval):
    """A v0.2 P2_METHOD_COMPARISON manifest with its sealed result.

    `label` only keeps fixtures apart: the run_id is the runner's form,
    p2-{method}-kanana-c0-{rev8}, over a revision derived from the label.
    """
    revision = hashlib.sha1(f"{label}/{method}".encode()).hexdigest()
    run_id = f"p2-{method.lower()}-kanana-c0-{revision[:8]}"
    manifest = fx.stage2(run_id)
    (fx.root / manifest["artifacts"]["result_path"]).unlink()
    manifest["environment"]["source_revision"] = revision
    hybrid = method == "HYBRID"
    manifest.update(schema_version="run-manifest-v0.2", stage="P2_METHOD_COMPARISON")
    manifest["candidate"]["embedding"] = dict(
        candidate_id="model-p2", provider="local", model="org/model-p2", version="c" * 40,
        config=dict(pooling="mean"))
    manifest["retrieval"] = dict(
        method=method, k_values=[1, 3, 5], k_max=7,
        candidate_depth=20 if hybrid else None,
        sparse=copy.deepcopy(SPARSE) if hybrid else None,
        fusion=copy.deepcopy(FUSION) if hybrid else None)
    manifest["retrieval"].update(retrieval)
    result_path = f"evaluation/results/{run_id}.json"
    written = fx.write(result_path, integrity.canonical_bytes(p2_result(manifest)).decode("utf-8"))
    manifest["artifacts"] = dict(result_path=result_path, result_sha256=sha(written))
    return manifest


class Phase2ManifestTest(Base):
    """Spec v0.2 §4.0 / §4.5.1 / §5.4 and RM3 / RM6 / RM7 extensions."""

    def test_valid_dense_and_hybrid(self):
        self.assertEqual(self.manifest_errors(phase2(self.fx, "p2-dense", "DENSE")), [])
        self.assertEqual(self.manifest_errors(phase2(self.fx, "p2-hybrid")), [])

    def test_v01_manifest_keeps_v01_rules(self):
        # Backward compatibility: an unchanged v0.1 manifest is still valid ...
        self.assertEqual(self.manifest_errors(self.fx.stage2("v01-run")), [])
        # ... and cannot carry v0.2 fields or values under its own version.
        manifest = self.fx.stage2("v01-hybrid")
        manifest["retrieval"].update(method="HYBRID")
        self.assertRule(self.manifest_errors(manifest), "RM1", "retrieval/method")
        manifest = self.fx.stage2("v01-depth")
        manifest["retrieval"]["candidate_depth"] = None
        self.assertRule(self.manifest_errors(manifest), "RM1", "Additional properties")
        manifest = self.fx.stage2("v01-stage")
        manifest["stage"] = "P2_METHOD_COMPARISON"
        self.assertRule(self.manifest_errors(manifest), "RM1", "stage")

    def test_unknown_schema_version(self):
        manifest = phase2(self.fx, "p2-unknown")
        manifest["schema_version"] = "run-manifest-v9"
        self.assertRule(self.manifest_errors(manifest), "RM1", "schema_version")

    def test_v02_requires_every_hybrid_key(self):
        manifest = phase2(self.fx, "p2-missing-key", "DENSE")
        del manifest["retrieval"]["fusion"]
        self.assertRule(self.manifest_errors(manifest), "RM1", "'fusion' is a required property")

    def test_hybrid_without_fusion_sparse_or_depth(self):
        for field in ("fusion", "sparse", "candidate_depth"):
            with self.subTest(field=field):
                manifest = phase2(self.fx, f"p2-no-{field.replace('_', '-')}", **{field: None})
                self.assertRule(self.manifest_errors(manifest), "RM7",
                                f"method=HYBRID requires retrieval.{field}")

    def test_dense_with_hybrid_only_fields(self):
        manifest = phase2(self.fx, "p2-dense-fusion", "DENSE", fusion=copy.deepcopy(FUSION))
        self.assertRule(self.manifest_errors(manifest), "RM7",
                        "method=DENSE must not record hybrid-only field retrieval.fusion")
        manifest = phase2(self.fx, "p2-dense-depth", "DENSE", candidate_depth=20)
        self.assertRule(self.manifest_errors(manifest), "RM7", "retrieval.candidate_depth")

    def test_candidate_depth_below_k_max(self):
        manifest = phase2(self.fx, "p2-shallow", candidate_depth=5)
        self.assertRule(self.manifest_errors(manifest), "RM7", "candidate_depth 5 must be >= k_max 7")
        self.assertEqual(self.manifest_errors(phase2(self.fx, "p2-exact-depth", candidate_depth=7)), [])

    def test_identifier_config_contradictions(self):
        cases = {
            "p2-k-mismatch": ("fusion", dict(FUSION, config=dict(k=20)), "contradicts fusion_id"),
            "p2-k-missing": ("fusion", dict(FUSION, config={}), "fusion.config.k"),
            "p2-k1-mismatch": ("sparse", dict(SPARSE, config=dict(k1=1.5, b=0.75)), "sparse.config.k1"),
            "p2-b-missing": ("sparse", dict(SPARSE, config=dict(k1=1.2)), "sparse.config.b"),
            "p2-tokenizer": ("sparse", dict(SPARSE, tokenizer_id="tok-v2"), "does not name tokenizer_id"),
        }
        for run_id, (field, value, fragment) in cases.items():
            with self.subTest(run_id=run_id):
                manifest = phase2(self.fx, run_id, **{field: value})
                self.assertRule(self.manifest_errors(manifest), "RM7", fragment)

    def test_hybrid_component_moving_version(self):
        manifest = phase2(self.fx, "p2-moving", fusion=dict(FUSION, version="latest"))
        self.assertRule(self.manifest_errors(manifest), "RM5", "retrieval.fusion.version")

    def test_phase1_stage_rejects_hybrid_under_v02(self):
        manifest = phase2(self.fx, "p2-stage2-hybrid")
        manifest["stage"] = "STAGE_2"
        self.assertRule(self.manifest_errors(manifest), "RM3", "requires retrieval.method = DENSE")

    def test_p2_requires_c0_controls_and_evaluation(self):
        manifest = phase2(self.fx, "p2-c1")
        manifest["controls"]["chunking"] = component("C1", size=400)
        self.assertRule(self.manifest_errors(manifest), "RM3", "controls.chunking.control_id = C0")
        manifest = phase2(self.fx, "p2-no-eval")
        manifest["evaluation"] = None
        self.assertRule(self.manifest_errors(manifest), "RM3", "requires evaluation")

    def test_series_allows_method_variation_only(self):
        dense, hybrid = phase2(self.fx, "p2-a", "DENSE"), phase2(self.fx, "p2-b")
        self.assertEqual(self.collection_errors(dense, hybrid), [])

    def test_series_rejects_embedding_or_hybrid_config_drift(self):
        dense, hybrid = phase2(self.fx, "p2-c", "DENSE"), phase2(self.fx, "p2-d")
        hybrid["candidate"]["embedding"]["version"] = "d" * 40
        self.assertRule(self.collection_errors(dense, hybrid), "RM6", "P2 embedding candidate")
        tuned = phase2(self.fx, "p2-e", fusion=dict(FUSION, fusion_id="rrf-k=20", config=dict(k=20)))
        self.assertRule(self.collection_errors(phase2(self.fx, "p2-f"), tuned),
                        "RM6", "P2 hybrid configuration")
        deeper = phase2(self.fx, "p2-g", candidate_depth=50)
        self.assertRule(self.collection_errors(phase2(self.fx, "p2-h"), deeper),
                        "RM6", "P2 hybrid configuration")


MISSING = object()

# Each P2 stage's result layout: the manifest schema it is recorded under and the integrity module that
# owns its result schema / kind. Both keep the protocol, corpus and Golden identity in `computation`.
P2_LAYOUTS = {rm.P2_STAGE: ("run-manifest-v0.2", integrity),
              rm.P2_FINAL_STAGE: ("run-manifest-v0.3", final_integrity)}


def at(value, *keys):
    """The nested value, or MISSING when the result does not carry that field."""
    for key in keys:
        if not isinstance(value, dict) or key not in value:
            return MISSING
        value = value[key]
    return value


def mirror_errors(manifest, data):
    """Where each manifest field lives in the result artifact of its stage.

    Phase 1 results (Spec §10.1; Stage 2/3 minimal runs) carry the Benchmark Plan
    in `provenance.benchmark_plan`. A P2 result (Spec §5.4, §10.2) is a
    `phase2-method-run-v1` (M4-4) or `phase2-final-method-run-v1` (M4-7) artifact whose
    protocol, corpus and Golden identity sit in `computation`. A field absent from the
    result is reported, never skipped.
    """
    result = json.loads(data)
    errors = []

    def absent(value):
        parts = value.values() if isinstance(value, dict) else value if isinstance(value, list) else [value]
        return any(part is MISSING for part in parts)

    def check(name, recorded, actual):
        if absent(recorded) or absent(actual):
            errors.append(f"{name}: missing")
        elif recorded != actual:
            errors.append(f"{name}: differs")

    stage, inputs, env = manifest["stage"], manifest["inputs"], manifest["environment"]
    check("result_sha256", manifest["artifacts"]["result_sha256"], hashlib.sha256(data).hexdigest())
    check("stage", stage, at(result, "stage"))
    check("source_revision", env["source_revision"], at(result, "provenance", "source_revision"))
    check("working_tree_dirty", env["working_tree_dirty"], at(result, "provenance", "working_tree_dirty"))
    check("language_version", env["runtime"]["language_version"], at(result, "environment", "python"))
    check("accelerator", env["hardware"]["accelerator"], at(result, "environment", "accelerator"))
    embedding = manifest["candidate"]["embedding"]
    if stage in P2_LAYOUTS:
        manifest_schema, layout = P2_LAYOUTS[stage]
        computation = at(result, "computation")
        check("schema_version", manifest_schema, manifest["schema_version"])
        check("result schema_version", layout.RUN_SCHEMA, at(result, "schema_version"))
        check("result kind", layout.RUN_KIND, at(result, "kind"))
        check("run_class", "CANONICAL", at(result, "run_class"))
        check("run_id", manifest["run_id"], at(result, "run_id"))
        check("method", manifest["retrieval"]["method"], at(result, "method"))
        check("benchmark_series_id", manifest["benchmark_series_id"], at(computation, "benchmark_series_id"))
        check("protocol", [inputs[f"benchmark_plan_{k}"] for k in ("path", "sha256", "version")],
              [at(computation, "protocol", k) for k in ("path", "sha256", "version")])
        for name, prefix, version in (("corpus", "corpus_manifest", "corpus_version"),
                                      ("golden", "golden_dataset", "golden_dataset_version")):
            check(name, [inputs[f"{prefix}_path"], inputs[f"{prefix}_sha256"], inputs[version]],
                  [at(computation, "inputs", name, k) for k in ("path", "sha256", "version")])
        check("candidate", embedding, at(computation, "candidate"))
        check("controls", manifest["controls"], at(computation, "controls"))
        check("retrieval", manifest["retrieval"], at(computation, "retrieval"))
        check("evaluation", manifest["evaluation"], {
            "eligible_item_count": at(computation, "evaluation", "evaluable_item_count"),
            "eligible_item_ids": at(computation, "evaluation", "evaluable_item_ids"),
            "excluded_items": at(computation, "evaluation", "excluded_items"),
            "document_eligibility": at(computation, "evaluation", "document_eligibility")})
        return errors
    for _, layout in P2_LAYOUTS.values():
        if at(result, "schema_version") == layout.RUN_SCHEMA or at(result, "kind") == layout.RUN_KIND:
            errors.append(f"result layout: a {layout.RUN_SCHEMA} artifact under Phase 1 stage {stage}")
    check("benchmark_plan", inputs["benchmark_plan_sha256"], at(result, "provenance", "benchmark_plan", "sha256"))
    if stage == "STAGE_1":
        check("candidate", embedding["version"], at(result, "candidate", "revision"))
        check("golden", inputs["golden_dataset_sha256"], at(result, "source_golden", "sha256"))
        return errors
    computation = at(result, "computation")
    check("candidate", embedding["config"], at(computation, "candidate", "config"))
    for name in ("parser", "chunking", "search_store"):
        for key in ("control_id", "implementation", "config"):
            check(f"controls.{name}.{key}", manifest["controls"][name][key], at(computation, "controls", name, key))
    for field, source in (("eligible_item_ids", "evaluable_item_ids"), ("excluded_items", "excluded_items"),
                          ("document_eligibility", "document_eligibility")):
        check(f"evaluation.{field}", manifest["evaluation"][field], at(computation, "evaluation", source))
    check("k_values", manifest["retrieval"]["k_values"], at(computation, "retrieval", "k_values"))
    check("golden", inputs["golden_dataset_sha256"], at(computation, "inputs", "golden", "sha256"))
    return errors


def phase1_result(manifest):
    """A Stage 2/3 minimal-run result in the Phase 1 layout that `manifest` mirrors."""
    inputs, env, evaluation = manifest["inputs"], manifest["environment"], manifest["evaluation"]
    return dict(
        kind=f"{manifest['stage']}_MINIMAL_RUN", stage=manifest["stage"],
        environment=dict(python=env["runtime"]["language_version"], accelerator=env["hardware"]["accelerator"]),
        provenance=dict(source_revision=env["source_revision"], working_tree_dirty=env["working_tree_dirty"],
                        benchmark_plan=dict(path=inputs["benchmark_plan_path"],
                                            sha256=inputs["benchmark_plan_sha256"])),
        computation=dict(
            candidate=dict(config=manifest["candidate"]["embedding"]["config"]),
            controls=copy.deepcopy(manifest["controls"]),
            evaluation=dict(evaluable_item_ids=evaluation["eligible_item_ids"],
                            excluded_items=evaluation["excluded_items"],
                            document_eligibility=evaluation["document_eligibility"]),
            retrieval=dict(k_values=manifest["retrieval"]["k_values"]),
            inputs=dict(golden=dict(sha256=inputs["golden_dataset_sha256"]))))


class ResultMirrorTest(Base):
    """`mirror_errors`, the check CommittedManifestTest applies, per stage and version."""

    def mirror(self, manifest, result):
        data = json.dumps(result, sort_keys=True).encode("utf-8")
        manifest["artifacts"]["result_sha256"] = hashlib.sha256(data).hexdigest()
        return mirror_errors(manifest, data)

    def p2(self, method="HYBRID"):
        manifest = phase2(self.fx, f"mirror-{method}", method)
        return manifest, json.loads((self.fx.root / manifest["artifacts"]["result_path"]).read_bytes())

    def assertMirror(self, errors, fragment):
        self.assertTrue(any(e.startswith(fragment) for e in errors), f"expected {fragment!r}; got {errors}")

    def test_valid_phase1_and_phase2_results(self):
        manifest = self.fx.stage2("v01-mirror")
        self.assertEqual(self.mirror(manifest, phase1_result(manifest)), [])
        for method in ("DENSE", "HYBRID"):
            manifest = phase2(self.fx, f"mirror-valid-{method}", method)
            self.assertEqual(self.manifest_errors(manifest), [])
            data = (self.fx.root / manifest["artifacts"]["result_path"]).read_bytes()
            self.assertEqual(mirror_errors(manifest, data), [])

    def test_phase1_benchmark_plan_is_required(self):
        manifest = self.fx.stage2("v01-no-plan")
        result = phase1_result(manifest)
        del result["provenance"]["benchmark_plan"]
        self.assertMirror(self.mirror(manifest, result), "benchmark_plan: missing")
        result = phase1_result(manifest)
        result["provenance"]["benchmark_plan"]["sha256"] = HASH0
        self.assertMirror(self.mirror(manifest, result), "benchmark_plan: differs")

    def test_phase2_protocol_identity_is_required(self):
        manifest, result = self.p2()
        del result["computation"]["protocol"]
        self.assertMirror(self.mirror(manifest, result), "protocol: missing")
        manifest, result = self.p2()
        result["computation"]["protocol"]["version"] = "v2"
        self.assertMirror(self.mirror(manifest, result), "protocol: differs")

    def test_phase2_mirror_mismatches(self):
        mutations = {
            "retrieval": lambda r: r["computation"]["retrieval"].update(candidate_depth=50),
            "controls": lambda r: r["computation"]["controls"]["chunking"]["config"].update(size=1000),
            "golden": lambda r: r["computation"]["inputs"]["golden"].update(sha256=HASH0),
            "corpus": lambda r: r["computation"]["inputs"]["corpus"].update(version="corpus-y"),
            "candidate": lambda r: r["computation"]["candidate"].update(version="d" * 40),
            "evaluation": lambda r: r["computation"]["evaluation"].update(evaluable_item_count=0),
            "source_revision": lambda r: r["provenance"].update(source_revision="e" * 40),
            "run_class": lambda r: r.update(run_class="DIAGNOSTIC"),
        }
        for field, mutate in mutations.items():
            with self.subTest(field=field):
                manifest, result = self.p2()
                mutate(result)
                self.assertMirror(self.mirror(manifest, result), f"{field}: differs")

    def test_wrong_result_hash(self):
        manifest, _ = self.p2("DENSE")
        data = (self.fx.root / manifest["artifacts"]["result_path"]).read_bytes()
        manifest["artifacts"]["result_sha256"] = HASH0
        self.assertMirror(mirror_errors(manifest, data), "result_sha256: differs")

    def test_stage_and_version_mismatch(self):
        manifest, result = self.p2()
        manifest["schema_version"] = "run-manifest-v0.1"
        self.assertMirror(self.mirror(manifest, result), "schema_version: differs")
        # A Phase 1 result behind a P2 manifest.
        manifest, _ = self.p2()
        errors = self.mirror(manifest, phase1_result(dict(manifest, stage="STAGE_2")))
        for fragment in ("stage: differs", "result schema_version: missing", "protocol: missing"):
            self.assertMirror(errors, fragment)
        # A P2 result behind a Phase 1 manifest.
        _, result = self.p2()
        errors = self.mirror(self.fx.stage2("v01-holding-p2"), dict(result, stage="STAGE_2"))
        self.assertMirror(errors, "result layout")
        self.assertMirror(errors, "benchmark_plan: missing")


class FinalResultMirrorTest(unittest.TestCase):
    """`mirror_errors` on the canonical M4-7 `phase2-final-method-run-v1` results (read only).

    The protocol of a P2 result sits in `computation.protocol`, not in the Phase 1
    `provenance.benchmark_plan`; the mirror must follow the stage's layout and still
    report a manifest that disagrees with its result.
    """

    def setUp(self):
        self.paths = sorted((REPO / "evaluation/manifests").glob("run-p2-final-*.yaml"))
        if not self.paths:
            self.skipTest("no M4-7 final manifests")

    def pairs(self):
        for path in self.paths:
            manifest = rm.load(path)
            yield manifest, (REPO / manifest["artifacts"]["result_path"]).read_bytes()

    def test_final_manifests_mirror_their_results(self):
        for manifest, data in self.pairs():
            with self.subTest(run_id=manifest["run_id"]):
                self.assertEqual(manifest["stage"], rm.P2_FINAL_STAGE)
                self.assertEqual(mirror_errors(manifest, data), [])

    def test_a_final_manifest_that_disagrees_with_its_result_is_reported(self):
        for manifest, data in self.pairs():
            with self.subTest(run_id=manifest["run_id"]):
                wrong_protocol = copy.deepcopy(manifest)
                wrong_protocol["inputs"]["benchmark_plan_sha256"] = HASH0
                self.assertEqual(mirror_errors(wrong_protocol, data), ["protocol: differs"])
                wrong_series = copy.deepcopy(manifest)
                wrong_series["benchmark_series_id"] = "other-series"
                self.assertEqual(mirror_errors(wrong_series, data), ["benchmark_series_id: differs"])
                wrong_schema = copy.deepcopy(manifest)
                wrong_schema["schema_version"] = "run-manifest-v0.2"
                self.assertEqual(mirror_errors(wrong_schema, data), ["schema_version: differs"])

    def test_a_final_result_under_a_phase1_stage_is_reported(self):
        for manifest, data in self.pairs():
            with self.subTest(run_id=manifest["run_id"]):
                phase1 = copy.deepcopy(manifest)
                phase1["stage"] = "STAGE_2"
                errors = mirror_errors(phase1, data)
                self.assertTrue(any(e.startswith("result layout:") for e in errors), errors)


class CommittedManifestTest(unittest.TestCase):
    """The published manifests validate and agree with their result artifacts.

    Only `evaluation/manifests/` is published; failed-run records elsewhere
    (`evaluation/failed-runs/`) are not read.
    """

    def setUp(self):
        self.paths = sorted((REPO / "evaluation/manifests").glob("run-*.yaml"))
        if not self.paths:
            self.skipTest("no committed manifests")

    def test_rm1_to_rm12(self):
        for path in self.paths:
            with self.subTest(path=path.name):
                self.assertEqual(rm.validate_manifest(path), [])
        self.assertEqual(rm.validate_collection(self.paths), [])

    def test_no_published_series_is_quarantined(self):
        # Also parses every failed-run tombstone, so a broken one fails here.
        rejected = integrity.rejected_series(REPO)
        for path in self.paths:
            manifest = rm.load(path)
            with self.subTest(path=path.name):
                self.assertNotIn((manifest["environment"]["source_revision"], manifest["benchmark_series_id"]),
                                 rejected)

    def test_manifests_mirror_result_artifacts(self):
        for path in self.paths:
            manifest = rm.load(path)
            data = (REPO / manifest["artifacts"]["result_path"]).read_bytes()
            with self.subTest(path=path.name):
                self.assertEqual(mirror_errors(manifest, data), [])


if __name__ == "__main__":
    unittest.main()
