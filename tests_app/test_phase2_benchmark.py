"""Unit tests for the Phase 2 Dense vs Hybrid benchmark tooling (M4-4).

The protocol mechanics are tested here: frozen constants, production-component
checks, fidelity and output guards, and the pre-registered comparison rules
(protocol §8.1, §10). Running the real model is the measurement itself, not a
unit test.
"""

from __future__ import annotations

import dataclasses
import os
import subprocess
from dataclasses import asdict

import pytest

from dask.composition_root.config import Settings
from dask.composition_root.wiring import build_stack
from scripts import phase2_comparison as cmp
from scripts import phase2_integrity as integrity
from scripts import phase2_runner as runner


class HashEmbedding:
    """Deterministic stand-in so assembly, not encoding, is under test."""

    dimension = 8

    def embed_query(self, text):
        return [1.0] + [0.0] * (self.dimension - 1)

    def embed_documents(self, texts):
        return [self.embed_query(t) for t in texts]


def stack_for(method, **overrides):
    settings = Settings(app_name="t", environment="test", log_level="WARNING",
                        retrieval_mode=method,
                        retrieval_candidate_depth=runner.FROZEN_HYBRID["candidate_depth"], **overrides)
    return build_stack(settings, embedding=HashEmbedding())


# ----------------------------------------------------------------- runner


def test_code_constants_match_the_protocol() -> None:
    assert runner.check_code_constants() == runner.FROZEN_HYBRID


def test_changed_code_constant_is_refused(monkeypatch) -> None:
    from dask.ai.retrieval import rrf

    monkeypatch.setattr(rrf, "RRF_K", 20)
    with pytest.raises(runner.Phase2Error, match="rrf_k"):
        runner.check_code_constants()


def test_runner_settings_select_the_protocol_values() -> None:
    settings = runner.settings_for("HYBRID", "cuda", None)
    assert settings.retrieval_mode == "HYBRID"
    assert settings.retrieval_candidate_depth == 20
    assert settings.embedding_candidate_id == runner.CANDIDATE_ID
    assert settings.embedding_local_files_only is True


@pytest.mark.parametrize("method", runner.METHODS)
def test_both_methods_run_the_production_components(method) -> None:
    record = runner.inspect_components(stack_for(method), method)
    assert record["retrieval_service"] == "dask.ai.retrieval.service:RetrievalService"
    assert record["dense_index"].endswith(":InMemoryExactSearchIndex")
    if method == "DENSE":
        assert record["sparse_index"] is record["fusion"] is record["candidate_depth"] is None
    else:
        assert record["sparse_index"] == "dask.infrastructure.search.bm25:InMemoryBm25Index"
        assert record["hybrid_reader"] == "dask.infrastructure.search.hybrid_read:PublicationHybridReader"
        assert record["fusion"] == "dask.ai.retrieval.rrf:ReciprocalRankFusionPolicy"
        assert (record["fusion_id"], record["candidate_depth"]) == ("rrf-k=60", 20)


def test_a_stack_of_the_other_mode_is_refused() -> None:
    with pytest.raises(runner.Phase2Error, match="assembled mode"):
        runner.inspect_components(stack_for("DENSE"), "HYBRID")


def test_a_hybrid_stack_off_the_protocol_values_is_refused() -> None:
    stack = stack_for("HYBRID")
    stack.retrieval._hybrid = dataclasses.replace(stack.retrieval._hybrid, candidate_depth=50)
    with pytest.raises(runner.Phase2Error, match="candidate_depth"):
        runner.inspect_components(stack, "HYBRID")


def test_benchmark_only_fusion_is_refused() -> None:
    class CopiedRrf(type(stack_for("HYBRID").retrieval._hybrid.fusion)):
        pass

    stack = stack_for("HYBRID")
    stack.retrieval._hybrid = dataclasses.replace(stack.retrieval._hybrid, fusion=CopiedRrf())
    with pytest.raises(runner.Phase2Error, match="production RRF"):
        runner.inspect_components(stack, "HYBRID")


def test_partition_matches_the_phase1_reference() -> None:
    inputs = runner.load_inputs()
    items, excluded = runner.partition(inputs["items"], set(inputs["corpus_document_ids"]))
    reference = inputs["reference"]["evaluation"]
    assert [i["id"] for i in items] == reference["evaluable_item_ids"]
    assert excluded == reference["excluded_items"]


def test_moved_dense_ranking_is_refused() -> None:
    reference = {"rankings": {"q": [{"document_id": "a"}, {"document_id": "b"}]}}
    assert runner.check_phase1_fidelity("DENSE", {"q": ["a", "b"]}, reference)["all_match"]
    with pytest.raises(runner.Phase2Error, match="Phase 1 dense control moved"):
        runner.check_phase1_fidelity("DENSE", {"q": ["b", "a"]}, reference)


def test_output_locations(tmp_path) -> None:
    with pytest.raises(runner.Phase2Error, match="diagnostic"):
        runner.destination(runner.RESULTS / "p2-x.json", canonical=False)
    with pytest.raises(runner.Phase2Error, match="canonical"):
        runner.destination(tmp_path / "p2-x.json", canonical=True)
    assert runner.destination(tmp_path / "d.json", canonical=False) == (tmp_path / "d.json").resolve()


def test_k_boundary_ties() -> None:
    ranking = [{"document_id": d, "score": s} for d, s in (("a", 3), ("b", 2), ("c", 2), ("d", 1))]
    rows = {r["k"]: r for r in runner.k_boundary_ties({"q": ranking}, (1, 2, 5))}
    assert rows[1]["crosses_k_boundary"] is False
    assert rows[2]["crosses_k_boundary"] is True and rows[2]["tied_document_ids"] == ["b", "c"]
    assert rows[5]["boundary_applicable"] is False


def test_hybrid_record_passes_the_manifest_contract_shape() -> None:
    record = runner.retrieval_record("HYBRID")
    assert record["candidate_depth"] >= record["k_max"]
    assert record["sparse"]["scoring_id"].endswith("+" + record["sparse"]["tokenizer_id"])
    assert record["fusion"]["fusion_id"] == f"rrf-k={record['fusion']['config']['k']:g}"
    dense = runner.retrieval_record("DENSE")
    assert dense["candidate_depth"] is dense["sparse"] is dense["fusion"] is None


# ------------------------------------------------------------- comparison


@pytest.mark.parametrize(("a", "b", "expected"), [
    ([1, 1, 1], [1, 1, 1], "TIE"),
    ([0, 1, 1], [1, 1, 1], "WIN"),
    ([1, 1, 1], [0, 1, 1], "LOSS"),
    ([1, 0, 1], [0, 1, 1], "MIXED"),
])
def test_per_query_dominance(a, b, expected) -> None:
    assert cmp.dominance(a, b) == expected


def aggregate(suff_a, suff_b, mrr=(0.9, 0.9), recall=(1.0, 1.0)):
    metrics = {"mrr": {"dense": mrr[0], "hybrid": mrr[1]}}
    for k, x, y in zip((1, 3, 5), suff_a, suff_b):
        metrics[f"sufficiency@{k}"] = {"dense": x, "hybrid": y}
        metrics[f"document_recall_macro@{k}"] = {"dense": recall[0], "hybrid": recall[1]}
    return {"metrics": metrics}


OK_LATENCY = {"hybrid_acceptable": True, "comparable": True}


@pytest.mark.parametrize(("agg", "rows", "latency", "decision", "case"), [
    (aggregate((0.8, 1, 1), (0.9, 1, 1)), [], OK_LATENCY, "HYBRID SUPPORTED", "A"),
    (aggregate((0.8, 1, 1), (0.9, 1, 1)), [{"item_id": "q", "sufficiency_regressed": True}],
     OK_LATENCY, "INCONCLUSIVE", None),
    (aggregate((0.8, 1, 1), (0.9, 1, 1)), [], {"hybrid_acceptable": False, "comparable": True},
     "INCONCLUSIVE", None),
    (aggregate((0.8, 1, 1), (0.9, 0.9, 1)), [], OK_LATENCY, "INCONCLUSIVE", None),
    (aggregate((1, 1, 1), (1, 1, 1), mrr=(0.9, 0.95)), [], OK_LATENCY, "INCONCLUSIVE", None),
    (aggregate((1, 1, 1), (1, 1, 1)), [], OK_LATENCY, "DENSE PREFERRED", "B"),
    (aggregate((1, 1, 1), (1, 1, 1), mrr=(0.9, 0.8)), [], OK_LATENCY, "DENSE PREFERRED", "B"),
    (aggregate((0.9, 1, 1), (0.8, 1, 1)), [], OK_LATENCY, "DENSE PREFERRED", "C"),
])
def test_pre_registered_decision_table(agg, rows, latency, decision, case) -> None:
    result = cmp.decide(agg, [dict(r, sufficiency_regressed=r["sufficiency_regressed"]) for r in rows],
                        latency)
    assert (result["decision"], result["case"]) == (decision, case)


def test_slices_use_golden_fields_only() -> None:
    item = {"question_type": "ACADEMIC_SCHEDULE",
            "evidence_groups": [{"items": [{"document_id": "a", "evidence_form": "TABLE"},
                                           {"document_id": "b", "evidence_form": "TABLE"}]},
                                {"items": [{"document_id": "c", "evidence_form": "LIST"}]}],
            "hard_negatives": [{"document_id": "d", "temporal_conflict": True}],
            "partial_evidence_items": [{"document_id": "e"}]}
    assert cmp.slices_of(item) == [
        "question_type:ACADEMIC_SCHEDULE", "HAS_HARD_NEGATIVE", "TEMPORAL_CONFLICT_PRESENT",
        "HAS_PARTIAL_EVIDENCE", "MULTI_DOCUMENT_GROUP", "MULTI_GROUP",
        "evidence_form:LIST", "evidence_form:TABLE"]


# -------------------------------------------------- P1-01 source snapshot


def git(root, *args):
    subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A clean repository the runner's git calls operate on."""
    git(tmp_path, "init", "-q")
    git(tmp_path, "config", "user.email", "t@example.invalid")
    git(tmp_path, "config", "user.name", "t")
    (tmp_path / "src").mkdir()
    (tmp_path / "src/a.py").write_text("x = 1\n")
    (tmp_path / "evaluation/results").mkdir(parents=True)
    (tmp_path / "evaluation/results/.keep").write_text("")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "-qm", "init")
    monkeypatch.setattr(runner, "ROOT", tmp_path)
    monkeypatch.setattr(runner, "RESULTS", tmp_path / "evaluation/results")
    return tmp_path


def fake_run(mutation):
    """A run whose middle is a deterministic barrier: `mutation` runs there, no sleep."""
    def run_fn(method, device, *, canonical, snapshot, after, cache_dir):
        mutation()
        return {"schema_version": integrity.RUN_SCHEMA, "kind": integrity.RUN_KIND,
                "run_class": "CANONICAL", "stage": integrity.STAGE, "method": method,
                "run_id": f"p2-{method.lower()}-kanana-c0-{snapshot['head'][:8]}",
                "computation": {"retrieval": {"method": method}},
                "environment_guard": {"passed": True},
                "provenance": runner.provenance(snapshot, canonical)}
    return run_fn


def canonical_target(repo):
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True).stdout
    return repo / "evaluation/results" / f"p2-dense-kanana-c0-{head[:8]}.json"


def execute(repo, mutation):
    return runner.execute("DENSE", "cuda", canonical=True, target=canonical_target(repo),
                          run_fn=fake_run(mutation))


def test_unchanged_tree_publishes_a_sealed_artifact(repo) -> None:
    artifact, digest = execute(repo, lambda: None)
    data = canonical_target(repo).read_bytes()
    assert integrity.sha256_bytes(data) == digest
    assert integrity.verify_run(data)["provenance"]["source_snapshot_reverified_before_publish"] is True


@pytest.mark.parametrize("mutation", ["tracked", "staged", "untracked", "untracked_in_results", "head"])
def test_mid_run_source_change_blocks_publication(repo, mutation) -> None:
    def change():
        if mutation == "tracked":
            (repo / "src/a.py").write_text("x = 2\n")
        elif mutation == "staged":
            (repo / "src/b.py").write_text("y = 1\n")
            git(repo, "add", "src/b.py")
        elif mutation == "untracked":
            (repo / "notes.py").write_text("z = 1\n")
        elif mutation == "untracked_in_results":
            # Inside evaluation/results but not an allowed output name.
            (repo / "evaluation/results/p2-helper.py").write_text("z = 1\n")
        else:
            git(repo, "commit", "-q", "--allow-empty", "-m", "moved")

    target = canonical_target(repo)
    with pytest.raises(runner.Phase2Error, match="source tree changed during the run"):
        execute(repo, change)
    assert not target.exists()


def test_already_dirty_tracked_file_edited_again_is_caught(repo) -> None:
    (repo / "src/a.py").write_text("x = 2\n")
    snapshot = runner.source_snapshot()
    (repo / "src/a.py").write_text("x = 3\n")  # same path list, different content
    with pytest.raises(runner.Phase2Error, match="tracked"):
        runner.verify_snapshot_unchanged(snapshot)


def test_allowed_output_appearing_mid_run_is_tolerated(repo) -> None:
    other = repo / "evaluation/results/p2-comparison-0000000.json"
    execute(repo, lambda: other.write_text("{}"))
    assert canonical_target(repo).exists()


def test_dirty_tree_refused_before_the_run(repo) -> None:
    (repo / "notes.txt").write_text("x")
    calls = []
    with pytest.raises(runner.Phase2Error, match="uncommitted"):
        runner.execute("DENSE", "cuda", canonical=True, target=canonical_target(repo),
                       run_fn=lambda *a, **k: calls.append(1))
    assert calls == []


@pytest.mark.parametrize(("path", "allowed"), [
    ("evaluation/results/p2-dense-kanana-c0-abcdef12.json", True),
    ("evaluation/manifests/run-p2-dense-kanana-c0-abcdef12.yaml", True),
    ("evaluation/results/p2-x.py", False),
    ("evaluation/results/p2-dir/code.json", False),
    ("evaluation/results/stage2-x.json", False),
    ("src/evaluation/results/p2-x.json", False),
])
def test_output_exclusion_is_narrow(path, allowed) -> None:
    assert integrity.is_allowed_output(path) is allowed


# ------------------------------------------------ P1-02 reference environment


def test_reference_profile_comes_from_the_phase1_artifact() -> None:
    profile = runner.reference_profile()
    assert profile["source"]["sha256"] == runner.REFERENCE_LATENCY_SHA256
    assert profile["gpus"] == [["NVIDIA GeForce RTX 4090", "24564 MiB"]]
    assert (profile["device"], profile["host_ram_class_gib"]) == ("cuda", 128)


REFERENCE = {"device": "cuda", "gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]], "host_ram_class_gib": 128}
HOST = 134794547200  # the reference host's MemTotal


@pytest.mark.parametrize(("device", "gpus", "memory", "fragment"), [
    ("cpu", REFERENCE["gpus"], HOST, "device"),
    ("cuda", None, HOST, "nvidia-smi unavailable"),
    ("cuda", [["NVIDIA A100-SXM4-80GB", "81920 MiB"]], HOST, "GPUs"),
    ("cuda", [["NVIDIA GeForce RTX 4090", "24564 MiB"]] * 2, HOST, "GPUs"),
    ("cuda", [["NVIDIA GeForce RTX 4090", "16376 MiB"]], HOST, "GPUs"),
    ("cuda", REFERENCE["gpus"], 96 * 2 ** 30, "host RAM class"),
])
def test_hardware_mismatches(device, gpus, memory, fragment) -> None:
    problems = runner.hardware_mismatches(device, {"gpus": gpus, "host_memory_total_bytes": memory}, REFERENCE)
    assert any(fragment in p for p in problems), problems


def test_reference_hardware_accepted() -> None:
    observed = {"gpus": REFERENCE["gpus"], "host_memory_total_bytes": HOST}
    assert runner.hardware_mismatches("cuda", observed, REFERENCE) == []


def test_other_gpu_processes_policy() -> None:
    own = os.getpid()
    assert runner.other_gpu_processes("", own) == []
    assert runner.other_gpu_processes(f"{own}, python, 9000 MiB", own) == []
    assert runner.other_gpu_processes(f"{own}, python, 9000 MiB\n42, other, 100 MiB", own) == ["42, other, 100 MiB"]
    assert runner.other_gpu_processes(None, own) is None


def test_execution_order_rules(repo) -> None:
    snapshot = runner.source_snapshot()
    assert runner.execution_record("DENSE", None, True, snapshot)["position"] == 1
    with pytest.raises(runner.Phase2Error, match="takes no --after"):
        runner.execution_record("DENSE", "x.json", True, snapshot)
    with pytest.raises(runner.Phase2Error, match="requires --after"):
        runner.execution_record("HYBRID", None, True, snapshot)
    assert runner.execution_record("HYBRID", None, False, snapshot)["predecessor"] is None


def test_hybrid_chains_to_the_verified_dense_result(repo) -> None:
    dense, _ = execute(repo, lambda: None)
    path = canonical_target(repo)
    record = runner.execution_record("HYBRID", path, True, runner.source_snapshot())
    assert record["position"] == 2
    assert record["predecessor"] == integrity.run_identity(integrity.path_label(path, repo),
                                                           path.read_bytes(), dense)


# -------------------------------------------------- P1-03 candidate guard


@pytest.fixture(scope="module")
def reference_candidate():
    return runner.load_inputs()["reference"]["candidate"]


def frozen_config():
    from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES

    return asdict(FROZEN_CANDIDATES[runner.CANDIDATE_ID])


def test_current_kanana_config_equals_the_phase1_record(reference_candidate) -> None:
    guard = runner.check_candidate(frozen_config(), reference_candidate)
    assert guard["exact_match"] and guard["fields"] == sorted(frozen_config())


@pytest.mark.parametrize("drift", [
    {"revision": "0" * 40},
    {"pooling": "cls"},
    {"query_prefix": "Query: "},
    {"normalization": "none"},
    {"max_length": 512},
    {"strip_input": 1},          # equal in Python, different in the record
    {"extra_field": True},
])
def test_candidate_drift_is_refused(reference_candidate, drift) -> None:
    config = {**frozen_config(), **drift}
    with pytest.raises(runner.Phase2Error, match="Phase 1 accepted config"):
        runner.check_candidate(config, reference_candidate)


def test_missing_candidate_field_is_refused(reference_candidate) -> None:
    config = frozen_config()
    del config["truncation"]
    with pytest.raises(runner.Phase2Error, match="truncation"):
        runner.check_candidate(config, reference_candidate)


def test_predecessor_without_a_passed_guard_is_refused(repo) -> None:
    execute(repo, lambda: None)
    path = canonical_target(repo)
    value = integrity.verify_run(path.read_bytes())
    value["environment_guard"]["passed"] = False
    path.write_bytes(integrity.canonical_bytes(integrity.seal_run(value)))
    with pytest.raises(runner.Phase2Error, match="environment guard"):
        runner.execution_record("HYBRID", path, True, runner.source_snapshot())
