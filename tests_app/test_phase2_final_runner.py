"""Phase 2 final runner (M4-7): gates, chain, measurement, trace, publication, synthetic E2E.

No model is loaded, no GPU is used and nothing here is a benchmark. The production
composition root (`build_stack`) assembles the production `RetrievalService`, dense index,
BM25 index, hybrid reader and RRF policy; only the embedding and the reranker are
deterministic stand-ins (a hashed bag of words, and a token-overlap scorer named like the
production adapter so the frozen component record matches). The corpus is seven short
synthetic documents indexed through the production `bootstrap_index`, with a plain-text
parser. The frozen Golden / corpus hashes are patched to the fixture's, as in
`tests/test_phase2_final.py`.

The manifest emitter and the final triple gate need PyYAML and jsonschema, which only the
evaluation runtime has, so the E2E hands the runner-produced results to that runtime in a
child process. That also checks the sealed result across the Python 3.12 / 3.10 boundary.
"""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import zlib
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace

import pytest

from dask.composition_root.config import Settings
from dask.composition_root.wiring import build_document_registry, build_stack
from dask.composition_root.bootstrap import bootstrap_index
from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES
from dask.infrastructure.reranking import transformers_bge as adapter
from dask.knowledge.document import SourceDocument
from dask.knowledge.parsing import ParsedDocument, TextBoundary
from scripts import phase2_final_comparison as comparison
from scripts import phase2_final_integrity as integrity
from scripts import phase2_final_runner as runner
from scripts import phase2_runner as m44

REPO = Path(__file__).resolve().parents[1]
EVALUATION_PYTHON = REPO / ".venv-stage1/bin/python"
DENSE, HYBRID, RERANK = integrity.METHODS

# ---------------------------------------------------------------- synthetic data

TEXTS = {
    "doc-a": "alpha schedule calendar notice",
    "doc-b": "beta fee payment notice",
    "doc-c": "gamma guide admission notice",
    "doc-d": "delta dormitory rule notice",
    "doc-e": "epsilon meal plan notice",
    "doc-f": "zeta library hours notice",
    "doc-g": "eta bus route notice",
}


def evidence(document_id):
    return {"document_id": document_id, "evidence_form": "TABLE"}


GOLDEN = [
    {"id": "q-1", "query": "alpha schedule", "question_type": "ACADEMIC_SCHEDULE",
     "evidence_groups": [{"items": [evidence("doc-a")]}]},
    {"id": "q-2", "query": "beta fee", "question_type": "ADMISSION",
     "evidence_groups": [{"items": [evidence("doc-b")]}]},
    {"id": "q-3", "query": "gamma guide", "question_type": "ADMISSION",
     "evidence_groups": [{"items": [evidence("doc-c")]}]},
    {"id": "q-4", "query": "dormitory lights out", "question_type": "STUDENT_LIFE", "evidence_groups": []},
]
CORPUS = [{"document_id": d, "topic_slug": d, "supersedes": None} for d in TEXTS]


def jsonl(records):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records)


class FakeEmbedding:
    """A hashed bag of words: deterministic, no model."""

    dimension = 16

    def embed_query(self, text):
        vector = [0.0] * self.dimension
        for token in text.split():
            vector[zlib.crc32(token.encode()) % self.dimension] += 1.0
        vector[0] += 0.001  # never the zero vector
        return vector

    def embed_documents(self, texts):
        return [self.embed_query(t) for t in texts]


class PlainTextParser:
    supported_source_types = frozenset({"PDF"})

    def parse(self, document):
        text = document.content.decode("utf-8")
        return ParsedDocument(document.document_id, document.source_type, text,
                              (TextBoundary("page", 1, 0, len(text)),))


class TransformersBgeReranker:
    """A stand-in named like the production adapter, so the frozen component record is the real one."""

    device = "cuda"

    def __init__(self):
        self.calls = 0
        self._model = SimpleNamespace(parameters=lambda: [SimpleNamespace(dtype="torch.float16",
                                                                           device=SimpleNamespace(type="cuda"))])

    def score(self, query, passages):
        self.calls += 1
        q = set(query.split())
        return tuple(float(len(q & set(p.split()))) for p in passages)  # exact ties are common


def documents():
    return [SourceDocument(document_id=d, source_type="PDF", title=d, source_name=f"{d}.pdf",
                           content=text.encode()) for d, text in TEXTS.items()]


class SpyClock:
    """Real timing plus a record of which calls were bracketed by a synchronize."""

    def __init__(self):
        self.syncs: list[bool] = []

    def time(self, fn, *, sync=True):
        import time

        self.syncs.append(sync)
        start = time.perf_counter_ns()
        value = fn()
        return time.perf_counter_ns() - start, value


class FakeBackend(runner.RealBackend):
    """The production stack with stand-in embedding and reranker over the synthetic corpus."""

    def __init__(self, root, *, chunk_matches=True):
        super().__init__(root)
        self.chunk_matches = chunk_matches
        self.rerankers: list[TransformersBgeReranker] = []
        self.clocks: list[SpyClock] = []
        self.loaded = 0
        self._reference = None

    # ---- inputs
    def load_inputs(self):
        self.loaded += 1
        identities = {name: dict(value) for name, value in integrity.FROZEN_INPUTS.items()}
        identities["p0_parse_report"] = {"path": "evaluation/parsed/pilot-v0.1/parse-report.json", "sha256": "9" * 64}
        identities["metric_implementation"] = {"implementation": "scripts.stage2_metrics:evaluate",
                                               "path": "scripts/stage2_metrics.py", "sha256": "8" * 64}
        config = asdict(FROZEN_CANDIDATES[m44.CANDIDATE_ID])
        return {"identities": identities, "items": copy.deepcopy(GOLDEN), "corpus_document_ids": sorted(TEXTS),
                "p0_texts": {}, "p0_control": {}, "c0_chunks": [],
                "reference": {"candidate": {"config": config, "config_sha256": integrity.compact_sha256(config),
                                            "model": config["model"], "revision": config["revision"]},
                              "rankings": self.reference_rankings(),
                              "evaluation": {"evaluable_item_ids": ["q-1", "q-2", "q-3"],
                                             "excluded_items": [{"item_id": "q-4", "reason_code": "UNANSWERABLE",
                                                                 "blocking_document_ids": [], "detail": None}]}}}

    def reference_rankings(self):
        """The Phase 1 dense control: the production DENSE path over the same corpus."""
        if self._reference is None:
            runtime = self.build_runtime(DENSE, "cuda", None, {}, SpyClock())
            self._reference = {
                item["id"]: [{"document_id": e.document_id} for e in runtime.stack.retrieval.retrieve(
                    runner_context(item["query"]), top_k=runner.K_MAX).evidence]
                for item in GOLDEN if item["evidence_groups"]}
        return self._reference

    def git_blob(self, path):
        return "git-blob:" + "5" * 40

    # ---- environment
    def reference_profile(self):
        return {"source": {"path": "x", "sha256": "0" * 64}, "device": "cuda",
                "accelerator": "NVIDIA GeForce RTX 4090", "gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]],
                "host_ram_class_gib": 128}

    def observe_hardware(self):
        return {"gpus": [["NVIDIA GeForce RTX 4090", "24564 MiB"]], "host_memory_total_bytes": 134794547200}

    def hardware_mismatches(self, device, observed, profile):
        return []

    def gpu_snapshot(self):
        return ""

    def clock(self, device):
        self.clocks.append(SpyClock())
        return self.clocks[-1]

    def resources(self, device):
        return 123456, 654321, []

    def environment(self, device, gpu_at_start):
        digest = integrity.sha256_bytes((self.root / "uv.lock").read_bytes())
        return {"os": "Linux-fixture", "architecture": "x86_64", "cpu": "cpu-fixture", "logical_cpus": 32,
                "memory_total_bytes": 134794547200, "python": "3.12.14",
                "dependency_lock": {"path": "uv.lock", "sha256": digest}, "packages": {"torch": "fixture"},
                "torch_num_threads": 24, "torch_num_interop_threads": 24, "device": device,
                "accelerator": "NVIDIA GeForce RTX 4090", "accelerator_detail": "fixture",
                "pdftotext": "pdftotext fixture", "other_gpu_compute_processes_at_start": gpu_at_start}

    # ---- the stack
    def build_runtime(self, method, device, cache_dir, inputs, clock):
        settings = Settings(app_name="t", environment="test", log_level="WARNING", retrieval_mode=method,
                            retrieval_candidate_depth=integrity.FROZEN_HYBRID["candidate_depth"])
        order, cold, recorder = [], {}, None
        if method == RERANK:
            ns, inner = clock.time(lambda: TransformersBgeReranker())
            self.rerankers.append(inner)
            cold["reranker_load"] = ns
            order.append("reranker_load")
            recorder = runner.RecordingReranker(inner)
        ns, embedding = clock.time(lambda: FakeEmbedding())
        cold["model_load"] = ns
        order.append("model_load")
        stack = build_stack(settings, embedding=embedding, reranker=recorder)
        components = runner.inspect_components(stack, method, recorder, reranker_class=TransformersBgeReranker)
        ns, indexed = clock.time(lambda: bootstrap_index(
            parser=PlainTextParser(), embedding=stack.embedding, search_index=stack.search_index,
            documents=documents(), registry=build_document_registry(stack.search_index),
            sparse_index=stack.sparse_index))
        cold["corpus_load_and_indexing"] = ns
        order.append("corpus_load_and_indexing")
        controls = {name: {"control_id": cid, "implementation": f"fixture.{cid}", "version": "1", "config": {}}
                    for name, cid in (("parser", "P0"), ("chunking", "C0"), ("search_store", "S0"))}
        return runner.Runtime(
            stack=stack, components=components, candidate_config=asdict(stack.candidate), cold=cold, order=order,
            indexed_document_ids=[d.document_id for d in indexed],
            chunk_check={"chunk_count": len(TEXTS), "document_count": len(TEXTS),
                         "matches_frozen_c0_payload": self.chunk_matches},
            recorder=recorder, controls=controls)


def runner_context(text):
    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext

    return QueryContext(text, ContextUsage(False, False, ContextUsageReason.NO_CONTEXT))


# ------------------------------------------------------------------- repository


def git(root, *args):
    subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


PROTOCOL_TEXT = "# Fixture final protocol\n\n```\nStatus: {status} (v1)\n```\n"


class Repo:
    """A committed throwaway repository holding the fixture's frozen inputs."""

    def __init__(self, root, monkeypatch, status="FROZEN"):
        self.root = Path(root)
        git(self.root, "init", "-q")
        git(self.root, "config", "user.email", "t@example.invalid")
        git(self.root, "config", "user.name", "t")
        real = dict(integrity.FROZEN_INPUTS)
        self.write(integrity.PROTOCOL, PROTOCOL_TEXT.format(status=status))
        self.write(real["golden"]["path"], jsonl(GOLDEN))
        self.write(real["corpus"]["path"], jsonl(CORPUS))
        self.write(f"{Path(real['corpus']['path']).parent.as_posix()}/corpus-scope.yaml", "corpus_version: pilot-v0.1\n")
        for name in ("phase1_plan", "c0_payload", "phase1_reference"):
            self.write(real[name]["path"], f"fixture {name}\n")
        self.write("uv.lock", "fixture-lock==1\n")
        self.write("src/code.py", "x = 1\n")
        self.write("evaluation/results/.keep", "")
        frozen = {name: {**value, "sha256": integrity.sha256_bytes((self.root / value["path"]).read_bytes())}
                  for name, value in real.items()}
        monkeypatch.setattr(integrity, "FROZEN_INPUTS", frozen)
        self.frozen = frozen
        self.commit("init")

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def commit(self, message):
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", message, "--allow-empty")

    def head(self):
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.root, capture_output=True,
                              text=True).stdout.strip()

    def target(self, method, head=None):
        return runner.expected_result(self.root, method, head or self.head())

    def execute(self, method, backend=None, *, after=None, canonical=True, target=None):
        backend = backend or FakeBackend(self.root)
        return runner.execute(method, backend, device="cuda", canonical=canonical,
                              target=target or self.target(method), root=self.root, after=after)

    def triple(self, backend=None):
        paths = {}
        for method in integrity.METHODS:
            self.execute(method, backend, after=paths.get(integrity.METHODS[integrity.METHODS.index(method) - 1])
                         if method != DENSE else None)
            paths[method] = self.target(method)
        return paths


@pytest.fixture
def repo(tmp_path, monkeypatch):
    return Repo(tmp_path, monkeypatch)


def read(path):
    return json.loads(Path(path).read_bytes())


def published(repo):
    """What the runner left in evaluation/results (the fixture's own committed inputs excluded)."""
    return sorted(p.name for p in (repo.root / "evaluation/results").iterdir() if p.name.startswith("p2-"))


def chain(repo, backend=None, upto=RERANK):
    """Run the methods in the frozen order, each in its own call, up to and including `upto`."""
    paths = {}
    for index, method in enumerate(integrity.METHODS):
        after = paths[integrity.METHODS[index - 1]] if index else None
        repo.execute(method, backend if method == upto else None, after=after)
        paths[method] = repo.target(method)
        if method == upto:
            break
    return paths


# ---------------------------------------------------------------------- gates


def test_a_draft_protocol_runs_nothing_canonical(tmp_path, monkeypatch) -> None:
    draft = Repo(tmp_path, monkeypatch, status="DRAFT")
    backend = FakeBackend(draft.root)
    with pytest.raises(runner.FinalRunError, match="Status is DRAFT, not FROZEN"):
        draft.execute(DENSE, backend)
    assert backend.loaded == 0 and backend.clocks == []  # nothing was loaded or built
    assert published(draft) == []


def test_there_is_no_flag_that_bypasses_a_canonical_gate() -> None:
    help_text = subprocess.run([sys.executable, "-m", "scripts.phase2_final_runner", "--help"], cwd=REPO,
                               capture_output=True, text=True, check=True).stdout
    for flag in ("--force", "--ignore-protocol", "--allow-draft", "--skip"):
        assert flag not in help_text
    assert "--canonical" in help_text and "--diagnostic-output" in help_text


def test_the_repository_protocol_is_not_runnable_while_it_is_a_draft() -> None:
    status = integrity.protocol_identity(REPO)["status"]
    if status == "FROZEN":
        pytest.skip("the protocol has been frozen")
    with pytest.raises(runner.FinalRunError, match="not FROZEN"):
        runner.protocol_gate(REPO, canonical=True)


def test_protocol_identity_is_read_from_the_bytes_on_disk(repo) -> None:
    before = integrity.protocol_identity(repo.root)
    repo.write(integrity.PROTOCOL, PROTOCOL_TEXT.format(status="FROZEN") + "\nmore\n")
    after = integrity.protocol_identity(repo.root)
    assert (before["status"], after["status"], before["version"]) == ("FROZEN", "FROZEN", "v1")
    assert before["sha256"] != after["sha256"]
    assert after["sha256"] == integrity.sha256_bytes((repo.root / integrity.PROTOCOL).read_bytes())
    source = (REPO / "scripts/phase2_final_runner.py").read_text(encoding="utf-8")
    assert "PROTOCOL_SHA" not in source and not any(
        len(token) == 64 and set(token) <= set("0123456789abcdef") and "protocol" in line.lower()
        for line in source.splitlines() for token in line.replace('"', " ").split())


def test_unknown_method_is_refused_before_anything_runs(repo) -> None:
    backend = FakeBackend(repo.root)
    with pytest.raises(runner.FinalRunError, match="method must be one of"):
        runner.execute("SPARSE", backend, device="cuda", canonical=True, target=repo.target(DENSE), root=repo.root)
    assert backend.loaded == 0
    with pytest.raises(SystemExit):
        runner.main(["--method", "SPARSE", "--device", "cuda", "--canonical"])


def test_dirty_tree_is_refused_before_the_run(repo) -> None:
    repo.write("src/code.py", "x = 2\n")
    backend = FakeBackend(repo.root)
    with pytest.raises(runner.FinalRunError, match="uncommitted"):
        repo.execute(DENSE, backend)
    assert backend.loaded == 0


def test_untracked_code_is_a_dirty_tree(repo) -> None:
    repo.write("src/new_tool.py", "x = 1\n")
    with pytest.raises(runner.FinalRunError, match="uncommitted"):
        repo.execute(DENSE)


def test_git_ignored_derived_inputs_are_pinned_not_tracked(repo) -> None:
    paths = runner.required_tracked_paths()
    assert integrity.FROZEN_INPUTS["c0_payload"]["path"] not in paths  # ignored on purpose, pinned by hash
    for name in ("golden", "corpus", "phase1_plan", "phase1_reference"):
        assert integrity.FROZEN_INPUTS[name]["path"] in paths
    assert integrity.PROTOCOL in paths and "uv.lock" in paths
    # An ignored, uncommitted C0 payload does not block a run; a changed one is caught by its hash.
    c0 = integrity.FROZEN_INPUTS["c0_payload"]["path"]
    git(repo.root, "rm", "-q", "--cached", c0)
    (repo.root / ".gitignore").write_text(str(Path(c0).parent) + "/\n")
    git(repo.root, "add", ".gitignore")
    git(repo.root, "commit", "-qm", "ignore the derived payload")
    repo.execute(DENSE)


def test_an_untracked_required_input_is_refused(repo) -> None:
    git(repo.root, "rm", "-q", "--cached", "uv.lock")
    git(repo.root, "commit", "-qm", "untrack the lock")
    (repo.root / ".gitignore").write_text("uv.lock\n")  # untracked but ignored: the snapshot cannot see it
    git(repo.root, "add", ".gitignore")
    git(repo.root, "commit", "-qm", "ignore it")
    with pytest.raises(runner.FinalRunError, match="not tracked"):
        repo.execute(DENSE)


def test_the_tree_changing_during_the_run_leaves_no_result(repo) -> None:
    class Mutating(FakeBackend):
        def resources(self, device):
            (self.root / "src/code.py").write_text("x = 3\n")
            return super().resources(device)

    with pytest.raises(runner.FinalRunError, match="source tree changed"):
        repo.execute(DENSE, Mutating(repo.root))
    assert published(repo) == []


def test_output_naming_is_enforced_for_a_canonical_run(repo) -> None:
    for wrong in (repo.root / "evaluation/results/p2-final-dense-kanana-c0-deadbeef.json",
                  repo.root / "evaluation/results/mine.json", repo.root / "scratch.json",
                  repo.target(HYBRID)):
        with pytest.raises(runner.FinalRunError, match="lives at"):
            repo.execute(DENSE, target=wrong)
    assert published(repo) == []


def test_a_diagnostic_run_stays_outside_the_results_directory(repo, tmp_path_factory) -> None:
    with pytest.raises(runner.FinalRunError, match="must not write into evaluation/results"):
        repo.execute(DENSE, canonical=False, target=repo.root / "evaluation/results/p2-x.json")
    outside = tmp_path_factory.mktemp("diag") / "dense.json"
    artifact, _ = repo.execute(DENSE, canonical=False, target=outside)
    assert artifact["run_class"] == "DIAGNOSTIC" and outside.exists()


def test_a_quarantined_revision_is_refused(repo, monkeypatch) -> None:
    monkeypatch.setattr(integrity, "rejected_series", lambda root=None: {(repo.head(), SERIES): "tombstone"})
    with pytest.raises(integrity.IntegrityError, match="previously rejected"):
        repo.execute(DENSE)


SERIES = integrity.SERIES_ID


def test_canonical_result_only_with_the_reference_environment(repo) -> None:
    class Wrong(FakeBackend):
        def hardware_mismatches(self, device, observed, profile):
            return ["GPUs differ"]

    with pytest.raises(runner.FinalRunError, match="not the reference environment"):
        repo.execute(DENSE, Wrong(repo.root))

    class Busy(FakeBackend):
        def gpu_snapshot(self):
            return "4242, python, 1024 MiB"

    with pytest.raises(runner.FinalRunError, match="GPU policy"):
        repo.execute(DENSE, Busy(repo.root))


# --------------------------------------------------------- frozen configuration


def test_changed_code_constant_is_refused(repo, monkeypatch) -> None:
    from dask.ai.retrieval import rrf

    dense = chain(repo, upto=DENSE)[DENSE]
    monkeypatch.setattr(rrf, "RRF_K", 20)
    with pytest.raises(m44.Phase2Error, match="rrf_k"):
        repo.execute(HYBRID, after=dense)


def test_changed_reranker_constants_are_refused(repo, monkeypatch) -> None:
    hybrid = chain(repo, upto=HYBRID)[HYBRID]
    for name, value in (("MODEL_REVISION", "a" * 40), ("MODEL_ID", "BAAI/other"), ("DTYPE", "float32"),
                        ("DEVICE", "cpu"), ("MAX_LENGTH", 512)):
        with monkeypatch.context() as patch:
            patch.setattr(adapter, name, value)
            backend = FakeBackend(repo.root)
            with pytest.raises(runner.FinalRunError, match="differs from protocol §5.2"):
                repo.execute(RERANK, backend, after=hybrid)
            assert backend.rerankers == []  # refused before any model was built


def test_candidate_depth_and_types_are_checked_on_the_assembled_stack() -> None:
    settings = Settings(app_name="t", environment="test", log_level="WARNING", retrieval_mode="HYBRID",
                        retrieval_candidate_depth=10)
    stack = build_stack(settings, embedding=FakeEmbedding())
    with pytest.raises(runner.FinalRunError, match="candidate_depth differs"):
        runner.inspect_components(stack, HYBRID)
    dense = build_stack(Settings(app_name="t", environment="test", log_level="WARNING", retrieval_mode="DENSE"),
                        embedding=FakeEmbedding())
    with pytest.raises(runner.FinalRunError, match="mode"):
        runner.inspect_components(dense, HYBRID)
    hybrid = build_stack(Settings(app_name="t", environment="test", log_level="WARNING", retrieval_mode="HYBRID"),
                         embedding=FakeEmbedding())
    with pytest.raises(runner.FinalRunError, match="no reranker"):
        runner.inspect_components(hybrid, HYBRID, runner.RecordingReranker(TransformersBgeReranker()))


def test_the_reranker_must_be_the_production_adapter_behind_the_recorder() -> None:
    inner = TransformersBgeReranker()
    recorder = runner.RecordingReranker(inner)
    settings = Settings(app_name="t", environment="test", log_level="WARNING", retrieval_mode="HYBRID_RERANK")
    stack = build_stack(settings, embedding=FakeEmbedding(), reranker=recorder)
    with pytest.raises(runner.FinalRunError, match="production adapter"):
        runner.inspect_components(stack, RERANK, recorder)  # the stand-in is not the production class
    plain = build_stack(settings, embedding=FakeEmbedding(), reranker=inner)
    with pytest.raises(runner.FinalRunError, match="recorded one"):
        runner.inspect_components(plain, RERANK, recorder, reranker_class=TransformersBgeReranker)


def test_frozen_candidate_mismatch_is_refused(repo) -> None:
    class Moved(FakeBackend):
        def load_inputs(self):
            inputs = super().load_inputs()
            inputs["reference"]["candidate"]["config"] = {**inputs["reference"]["candidate"]["config"],
                                                          "max_length": 1}
            return inputs

    with pytest.raises(m44.Phase2Error, match="reference candidate record is not self-consistent"):
        repo.execute(DENSE, Moved(repo.root))


def test_a_changed_chunk_set_is_refused_when_the_artifact_is_verified(repo) -> None:
    with pytest.raises(runner.FinalRunError, match="does not verify; nothing was written"):
        repo.execute(DENSE, FakeBackend(repo.root, chunk_matches=False))
    assert published(repo) == []


def test_the_evaluable_partition_must_equal_the_phase1_reference(repo) -> None:
    class Shifted(FakeBackend):
        def load_inputs(self):
            inputs = super().load_inputs()
            inputs["reference"]["evaluation"]["evaluable_item_ids"] = ["q-1", "q-2"]
            return inputs

    with pytest.raises(runner.FinalRunError, match="evaluable partition differs"):
        repo.execute(DENSE, Shifted(repo.root))


def test_the_dense_ranking_must_equal_the_phase1_reference(repo) -> None:
    class Moved(FakeBackend):
        def load_inputs(self):
            inputs = super().load_inputs()
            inputs["reference"]["rankings"]["q-1"].reverse()
            return inputs

    with pytest.raises(m44.Phase2Error, match="Phase 1 dense control moved"):
        repo.execute(DENSE, Moved(repo.root))


# ----------------------------------------------------------- predecessor chain


def test_dense_takes_no_predecessor_and_hybrid_needs_one(repo) -> None:
    snapshot = runner.source_snapshot(repo.root)
    with pytest.raises(runner.FinalRunError, match="takes no --after"):
        runner.execution_record(DENSE, repo.root / "anything.json", True, snapshot, repo.root)
    with pytest.raises(runner.FinalRunError, match="requires --after"):
        repo.execute(HYBRID)
    with pytest.raises(runner.FinalRunError, match="requires --after"):
        repo.execute(RERANK)
    dense, _ = repo.execute(DENSE)
    assert dense["execution"] == {"series_id": SERIES, "method_order": list(integrity.METHODS), "position": 1,
                                  "predecessor": None}


def test_the_chain_records_the_exact_bytes_of_each_predecessor(repo) -> None:
    paths = repo.triple()
    hybrid, rerank = read(paths[HYBRID]), read(paths[RERANK])
    assert hybrid["execution"]["predecessor"] == integrity.run_identity(
        f"evaluation/results/{paths[DENSE].name}", paths[DENSE].read_bytes(), read(paths[DENSE]))
    assert rerank["execution"]["predecessor"]["sha256"] == integrity.sha256_bytes(paths[HYBRID].read_bytes())
    assert [read(paths[m])["execution"]["position"] for m in integrity.METHODS] == [1, 2, 3]


def test_a_predecessor_of_the_wrong_method_is_refused(repo) -> None:
    paths = repo.triple()
    snapshot = runner.source_snapshot(repo.root)
    for method, wrong in ((HYBRID, paths[HYBRID]), (RERANK, paths[DENSE])):
        with pytest.raises(runner.FinalRunError, match="run, not"):
            runner.execution_record(method, wrong, True, snapshot, repo.root)


def test_a_predecessor_with_changed_bytes_is_refused(repo) -> None:
    repo.execute(DENSE)
    path = repo.target(DENSE)
    path.write_bytes(path.read_bytes().replace(b"model_load", b"model_lood", 1))
    with pytest.raises(runner.FinalRunError, match="not a valid final method run"):
        runner.execution_record(HYBRID, path, True, runner.source_snapshot(repo.root), repo.root)


def test_a_predecessor_of_another_series_is_refused(repo) -> None:
    repo.execute(DENSE)
    path = repo.target(DENSE)
    artifact = read(path)
    artifact["computation"]["benchmark_series_id"] = artifact["execution"]["series_id"] = "phase2-final-series-002"
    path.write_bytes(integrity.canonical_bytes(integrity.seal_run(artifact)))
    with pytest.raises(runner.FinalRunError, match="not a valid final method run"):
        runner.execution_record(HYBRID, path, True, runner.source_snapshot(repo.root), repo.root)
    # A diagnostic predecessor skips the frozen checks, so the series is checked on its own.
    artifact["run_class"] = "DIAGNOSTIC"
    path.write_bytes(integrity.canonical_bytes(integrity.seal_run(artifact)))
    with pytest.raises(runner.FinalRunError, match="another series"):
        runner.execution_record(HYBRID, path, False, runner.source_snapshot(repo.root), repo.root)


def test_a_predecessor_from_another_source_snapshot_is_refused(repo) -> None:
    repo.execute(DENSE)
    old = repo.target(DENSE)
    repo.write("src/code.py", "x = 99\n")
    repo.commit("a new revision")
    with pytest.raises(runner.FinalRunError, match="different source snapshot"):
        runner.execution_record(HYBRID, old, True, runner.source_snapshot(repo.root), repo.root)


def test_a_canonical_predecessor_must_be_at_its_canonical_path(repo) -> None:
    repo.execute(DENSE)
    moved = repo.root / "evaluation/results/p2-final-copy.json"
    moved.write_bytes(repo.target(DENSE).read_bytes())
    with pytest.raises(runner.FinalRunError, match="canonical predecessor must be"):
        runner.execution_record(HYBRID, moved, True, runner.source_snapshot(repo.root), repo.root)


def test_a_run_that_differs_from_its_predecessor_beyond_the_method_is_refused(repo) -> None:
    dense = chain(repo, upto=DENSE)[DENSE]

    class Changed(FakeBackend):
        def load_inputs(self):
            inputs = super().load_inputs()
            inputs["identities"]["p0_parse_report"] = {"path": "elsewhere.json", "sha256": "1" * 64}
            return inputs

    with pytest.raises(runner.FinalRunError, match="frozen inputs differ from its predecessor"):
        repo.execute(HYBRID, Changed(repo.root), after=dense)
    assert not repo.target(HYBRID).exists()


@pytest.mark.skipif(not (REPO / "evaluation/results/p2-dense-kanana-c0-73547235.json").exists(),
                    reason="M4-4 artifacts are not present")
def test_an_m44_artifact_is_never_a_predecessor(repo) -> None:
    m44_dense = REPO / "evaluation/results/p2-dense-kanana-c0-73547235.json"
    with pytest.raises(runner.FinalRunError, match="not a valid final method run"):
        runner.execution_record(HYBRID, m44_dense, True, runner.source_snapshot(repo.root), repo.root)
    with pytest.raises(runner.FinalRunError, match="not a valid final method run"):
        runner.execution_record(HYBRID, m44_dense, False, runner.source_snapshot(repo.root), repo.root)


# ------------------------------------------------------------- the three modes


def test_dense_and_hybrid_never_build_the_reranker(repo) -> None:
    backends = {DENSE: FakeBackend(repo.root), HYBRID: FakeBackend(repo.root)}
    for method in (DENSE, HYBRID):
        artifact, _ = repo.execute(method, backends[method], after=repo.target(DENSE) if method == HYBRID else None)
        assert backends[method].rerankers == []
        assert artifact["computation"]["retrieval"]["reranker"] is None
        assert artifact["computation"]["reranking"] is None
        assert artifact["computation"]["components"]["reranker"] is None


def test_the_real_backend_loads_the_reranker_only_for_hybrid_rerank(repo, monkeypatch) -> None:
    import dask.composition_root.bootstrap as bootstrap
    import dask.composition_root.wiring as wiring

    built = []
    fake = FakeBackend(repo.root)
    inputs = fake.load_inputs()
    monkeypatch.setattr(wiring, "build_embedding", lambda settings: FakeEmbedding())
    monkeypatch.setattr(wiring, "build_reranker", lambda settings: built.append(settings) or TransformersBgeReranker())
    monkeypatch.setattr(bootstrap, "load_corpus_package", lambda path: tuple(documents()))
    real_bootstrap = bootstrap.bootstrap_index
    monkeypatch.setattr(bootstrap, "bootstrap_index",
                        lambda **kw: real_bootstrap(**{**kw, "parser": PlainTextParser()}))
    monkeypatch.setattr(m44, "check_chunks", lambda stack, chunks: {"chunk_count": 7, "document_count": 7,
                                                                     "matches_frozen_c0_payload": True})
    monkeypatch.setattr(m44, "controls_record", lambda inputs: {})
    real = runner.RealBackend(repo.root)
    monkeypatch.setattr(runner, "inspect_components", lambda stack, method, recorder=None, **kw:
                        _REAL_INSPECT(stack, method, recorder, reranker_class=TransformersBgeReranker))
    counts = {}
    for method in integrity.METHODS:
        built.clear()
        runtime = real.build_runtime(method, "cpu", None, inputs, SpyClock())
        counts[method] = len(built)
        assert (runtime.recorder is not None) == (method == RERANK)
    assert counts == {DENSE: 0, HYBRID: 0, RERANK: 1}
    assert built[0].reranker_local_files_only is True


_REAL_INSPECT = runner.inspect_components


def test_the_recorder_is_a_pass_through_that_records_only_when_asked() -> None:
    inner = TransformersBgeReranker()
    recorder = runner.RecordingReranker(inner)
    assert recorder.score("a b", ["a", "b c"]) == inner.score("a b", ["a", "b c"])
    assert recorder.calls == []
    with recorder.observe() as seen:
        out = recorder.score("a b", ["a", "b c"])
    assert out == (1.0, 1.0) and seen.calls == [("a b", ("a", "b c"), (1.0, 1.0))]
    recorder.score("a", ["a"])
    assert recorder.calls == [] and recorder.recording is False


# --------------------------------------------------------- measurement, recorded


@pytest.fixture
def triple(repo):
    backend = FakeBackend(repo.root)
    paths = repo.triple(backend)
    return SimpleNamespace(repo=repo, backend=backend, paths=paths,
                           results={m: read(p) for m, p in paths.items()})


def test_the_three_results_verify_and_are_canonical(triple) -> None:
    for method, result in triple.results.items():
        integrity.verify_run(triple.paths[method].read_bytes(), method)
        assert result["run_class"] == "CANONICAL" and result["run_id"] == integrity.run_id_for(
            method, triple.repo.head())
        assert result["provenance"]["source_snapshot_reverified_before_publish"] is True
        assert result["computation"]["protocol"]["sha256"] == integrity.sha256_bytes(
            (triple.repo.root / integrity.PROTOCOL).read_bytes())
    assert triple.results[RERANK]["computation"]["retrieval"]["reranker"]["revision"] == adapter.MODEL_REVISION


def test_the_query_set_is_the_computed_evaluable_partition(triple) -> None:
    for result in triple.results.values():
        evaluation = result["computation"]["evaluation"]
        assert evaluation["evaluable_item_ids"] == ["q-1", "q-2", "q-3"]
        assert [e["item_id"] for e in evaluation["excluded_items"]] == ["q-4"]
        assert set(result["computation"]["rankings"]) == {"q-1", "q-2", "q-3"}
        assert all(len(rows) == runner.K_MAX for rows in result["computation"]["rankings"].values())


def test_exactly_twenty_measured_samples_and_no_warmup(triple) -> None:
    items = 3
    for method, result in triple.results.items():
        samples = result["latency"]["raw_samples"]
        assert {s["pass"] for s in samples} == set(range(20))
        for boundary, ks in integrity.WARM_BOUNDARIES[method].items():
            for k in ks:
                rows = [s for s in samples if s["boundary"] == boundary and s["k"] == k]
                assert len(rows) == 20 * items
                assert result["latency"]["warm"][boundary]["none" if k is None else str(k)]["count"] == 20 * items
        assert result["latency"]["protocol"]["warmup_passes"] == 3


def test_warmup_calls_happen_and_are_not_recorded(triple) -> None:
    # Reranker calls of HYBRID_RERANK: 1 cold + (K_max + traced) per item + 23 passes x (1 timed + 3 retrievals).
    inner = triple.backend.rerankers[0]
    assert inner.calls == 1 + 2 * 3 + (3 + 20) * 3 * 4
    recorded = triple.results[RERANK]["latency"]["raw_samples"]
    assert len(recorded) == 20 * 3 * sum(len(ks) for ks in integrity.WARM_BOUNDARIES[RERANK].values())


def test_nearest_rank_percentiles() -> None:
    samples = [(p + 1) * 1_000_000 for p in range(20)]
    summary = integrity.summarize_ms(samples)
    assert (summary["p50_ms"], summary["p95_ms"], summary["max_ms"], summary["count"]) == (10.0, 19.0, 20.0, 20)
    assert integrity.nearest_rank(list(range(1, 201)), 95) == 190
    assert integrity.nearest_rank([5], 95) == 5
    rows = [{"pass": p, "item_id": "q", "boundary": boundary, "k": k, "ns": ns}
            for boundary, ks in integrity.WARM_BOUNDARIES[DENSE].items() for k in ks
            for p, ns in enumerate(samples)]
    warm = runner.serialize_latency(rows, DENSE)
    assert warm["query_embedding"]["none"]["p95_ms"] == 19.0 and warm["retrieval"]["5"]["p50_ms"] == 10.0
    assert set(warm) == set(integrity.WARM_BOUNDARIES[DENSE])


def test_sync_boundaries_are_the_ones_that_can_queue_gpu_work(triple) -> None:
    assert runner.SYNC_BOUNDARIES == {"query_embedding": True, "dense_search": False, "legs_read": False,
                                      "sparse_leg": False, "fusion": False, "rerank": True, "retrieval": True}
    items, passes = 3, 23
    for method, clock in zip(integrity.METHODS, triple.backend.clocks):
        pass_calls = clock.syncs[-passes * items * (1 + 3 + 3 + (1 if method == RERANK else 0)):]
        per_query = 1 + 3 + 3 + (1 if method == RERANK else 0)
        assert len(pass_calls) == passes * items * per_query
        expected = {DENSE: (4, 3), HYBRID: (4, 3), RERANK: (5, 3)}[method]  # (synchronized, host-only)
        assert (sum(pass_calls), len(pass_calls) - sum(pass_calls)) == (
            expected[0] * passes * items, expected[1] * passes * items)


def test_the_cold_diagnostics_are_recorded_apart_from_the_decision_inputs(triple) -> None:
    assert set(triple.results[RERANK]["latency"]["cold_ns"]) == integrity.COLD_KEYS[RERANK]
    assert "reranker_load" not in triple.results[HYBRID]["latency"]["cold_ns"]
    assert triple.results[RERANK]["latency"]["phase_order"][0] == "reranker_load"
    assert triple.results[RERANK]["latency"]["phase_order"][-4:] == ["quality_pass", "warmup", "measured",
                                                                    "environment_metadata"]


def test_rerank_trace_comes_from_the_production_execution(triple) -> None:
    trace = triple.results[RERANK]["computation"]["reranking"]["per_item"]
    hybrid_rankings = triple.results[HYBRID]["computation"]["rankings"]
    final = triple.results[RERANK]["computation"]["rankings"]
    for item, rows in trace.items():
        # Candidate equality: exactly the same documents, chunks, order and RRF scores as the HYBRID run.
        assert [(r["document_id"], r["chunk_id"], r["fused_score"]) for r in rows] == [
            (r["document_id"], r["chunk_id"], r["score"]) for r in hybrid_rankings[item]]
        assert [r["fused_rank"] for r in rows] == list(range(1, len(rows) + 1))
        by_rank = sorted(rows, key=lambda r: r["rerank_rank"])
        assert [(r["document_id"], r["rerank_score"]) for r in by_rank][:runner.K_MAX] == [
            (r["document_id"], r["score"]) for r in final[item]]
        assert all(len(r["passage_sha256"]) == 64 for r in rows)
        # The reranker raw score is the stand-in's own output, not something the runner computed.
        query = next(g["query"] for g in GOLDEN if g["id"] == item).split()
        for row in rows:
            assert row["rerank_score"] == float(len(set(query) & set(TEXTS[row["document_id"]].split())))


def test_ties_keep_the_fused_order_in_the_recorded_trace(triple) -> None:
    rows = triple.results[RERANK]["computation"]["reranking"]["per_item"]["q-1"]
    tied = [r for r in rows if r["rerank_score"] == 0.0]
    assert len(tied) >= 2
    assert [r["rerank_rank"] for r in tied] == sorted(r["rerank_rank"] for r in tied)
    assert [r["fused_rank"] for r in tied] == sorted(r["fused_rank"] for r in tied)


def test_a_disagreeing_observation_stops_the_run(repo) -> None:
    class Backend(FakeBackend):
        def build_runtime(self, method, device, cache_dir, inputs, clock):
            runtime = super().build_runtime(method, device, cache_dir, inputs, clock)
            if method == RERANK:
                original = runtime.recorder.score

                def score(query, passages):
                    out = original(query, passages)
                    if runtime.recorder.recording:  # the recording no longer matches what was returned
                        runtime.recorder.calls[-1] = (query, tuple(passages), tuple(s + 1.0 for s in out))
                    return out

                runtime.stack.retrieval._hybrid.reranker.score = score
            return runtime

    chain(repo, upto=HYBRID)
    with pytest.raises(runner.FinalRunError, match="not what the reranker was sent and returned"):
        repo.execute(RERANK, Backend(repo.root), after=repo.target(HYBRID))
    assert not repo.target(RERANK).exists()


def test_a_reranker_that_is_not_deterministic_stops_the_run(repo) -> None:
    class Drifting(TransformersBgeReranker):
        def score(self, query, passages):
            out = super().score(query, passages)
            return tuple(s + self.calls * 1e-9 for s in out)

    class Backend(FakeBackend):
        def build_runtime(self, method, device, cache_dir, inputs, clock):
            runtime = super().build_runtime(method, device, cache_dir, inputs, clock)
            if method == RERANK:
                runtime.recorder.inner = Drifting()
            return runtime

    chain(repo, upto=HYBRID)
    with pytest.raises((runner.FinalRunError, integrity.IntegrityError)):
        repo.execute(RERANK, Backend(repo.root), after=repo.target(HYBRID))
    assert not repo.target(RERANK).exists()


def test_a_measured_result_that_differs_from_the_ranking_stops_the_run(repo) -> None:
    class Flaky(FakeBackend):
        def build_runtime(self, method, device, cache_dir, inputs, clock):
            runtime = super().build_runtime(method, device, cache_dir, inputs, clock)
            retrieval, calls = runtime.stack.retrieval, []
            real = retrieval.retrieve

            def retrieve(context, *, top_k=None):
                result = real(context, top_k=top_k)
                calls.append(top_k)
                if len(calls) > 40 and top_k == 1:  # after the quality pass: a different top-1
                    return type(result)(evidence=tuple(reversed(real(context, top_k=7).evidence))[:1],
                                        trace=result.trace)
                return result

            retrieval.retrieve = retrieve  # an instance attribute shadows the method
            return runtime

    with pytest.raises(runner.FinalRunError, match="measured results are not the K_max ranking"):
        repo.execute(DENSE, Flaky(repo.root))
    assert not repo.target(DENSE).exists()


# ------------------------------------------------------------------ publication


def test_failed_verification_leaves_no_artifact_and_no_temporary_file(repo, monkeypatch) -> None:
    def boom(data, label="x"):
        raise integrity.IntegrityError("forced")

    monkeypatch.setattr(integrity, "verify_run", boom)
    with pytest.raises(runner.FinalRunError, match="nothing was written"):
        repo.execute(DENSE)
    assert published(repo) == []
    assert not [p for p in (repo.root / "evaluation/results").iterdir() if p.name.startswith(".phase2")]


def test_a_result_is_never_overwritten(repo) -> None:
    repo.execute(DENSE)
    with pytest.raises(FileExistsError):
        repo.execute(DENSE)


def test_the_artifact_is_deterministic_canonical_bytes(triple) -> None:
    for method, path in triple.paths.items():
        data = path.read_bytes()
        assert data == integrity.canonical_bytes(json.loads(data))
        again = integrity.canonical_bytes(integrity.seal_run(json.loads(data)))
        assert again == data
        assert data.endswith(b"\n") and not data.endswith(b"\n\n")


def test_built_and_verified_by_one_schema(triple) -> None:
    for result in triple.results.values():
        assert set(result) == set(integrity.RUN_FIELDS) | {"computation_sha256", "payload_sha256"}
        assert set(result["computation"]) == set(integrity.COMPUTATION_FIELDS) | {"benchmark_series_id"}
        assert set(result["latency"]) == set(integrity.LATENCY_FIELDS)
    broken = copy.deepcopy(triple.results[DENSE])
    broken["computation"]["surprise"] = 1
    with pytest.raises(integrity.IntegrityError, match="computation fields"):
        integrity.verify_run(integrity.canonical_bytes(integrity.seal_run(broken)))


def test_the_source_snapshot_matches_the_m44_implementation(repo, monkeypatch) -> None:
    monkeypatch.setattr(m44, "ROOT", repo.root)
    ours = runner.source_snapshot(repo.root)
    theirs = m44.source_snapshot()
    assert ours == theirs
    repo.write("src/code.py", "x = 5\n")
    repo.write("untracked.txt", "u")
    assert runner.source_snapshot(repo.root) == m44.source_snapshot()


# ------------------------------------------------------------ synthetic end to end

CHILD = """
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from scripts import phase2_final_integrity as integrity, phase2_final_manifest as pm, phase2_final_validate as pv
from scripts import run_manifest as rm
root, mode, frozen = Path(sys.argv[2]), sys.argv[3], json.loads(sys.argv[4])
integrity.FROZEN_INPUTS = frozen
methods = integrity.METHODS
results = {m: root / "evaluation/results" / (integrity.run_id_for(m, sys.argv[5]) + ".json") for m in methods}
out = {}
(root / "evaluation/manifests").mkdir(parents=True, exist_ok=True)
if mode == "publish":
    out["published"] = [str(pm.publish(results[m], root=root).relative_to(root)) for m in methods]
manifests = [root / "evaluation/manifests" / ("run-" + integrity.run_id_for(m, sys.argv[5]) + ".yaml") for m in methods]
comparison = root / "evaluation/results" / integrity.comparison_name(sys.argv[5])
out["errors"] = pv.validate_triple(*manifests, comparison, root=root)
out["collection"] = rm.validate_collection(manifests, root=root)
print(json.dumps(out))
"""


def evaluation_child(repo, mode):
    if not EVALUATION_PYTHON.exists():
        pytest.skip("the evaluation runtime (.venv-stage1) is not present")
    done = subprocess.run([str(EVALUATION_PYTHON), "-I", "-c", CHILD, str(REPO), str(repo.root), mode,
                           json.dumps(repo.frozen), repo.head()], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def write_comparison(repo, paths):
    result = comparison.compare(paths, repo.root)
    comparison.admit(result, repo.root, head=repo.head())
    target = repo.root / "evaluation/results" / integrity.comparison_name(repo.head())
    comparison.output_destination(target, result, repo.root)
    integrity.write_new(target, integrity.canonical_bytes(result), ".t-")
    return target, result


def test_synthetic_end_to_end_is_valid_across_runtimes(triple) -> None:
    target, result = write_comparison(triple.repo, triple.paths)
    assert result["decision"]["decision"] in ("INCONCLUSIVE", "DENSE_BEST_MEASURED", "HYBRID_BEST_MEASURED",
                                              "HYBRID_RERANK_BEST_MEASURED")
    assert result["fairness"]["execution_chain"] == "VERIFIED"
    assert result["fairness"]["rerank_candidates_equal_hybrid_ranking"] is True
    outcome = evaluation_child(triple.repo, "publish")
    assert outcome["errors"] == [] and outcome["collection"] == []
    assert len(outcome["published"]) == 3
    comparison.verify_comparison(target, triple.repo.root)


def test_synthetic_end_to_end_rejects_a_tampered_artifact(triple) -> None:
    write_comparison(triple.repo, triple.paths)
    assert evaluation_child(triple.repo, "publish")["errors"] == []
    # One byte of the HYBRID_RERANK result moves: the manifest hash, the seal and the comparison all object.
    path = triple.paths[RERANK]
    path.write_bytes(path.read_bytes().replace(b"model_load", b"model_lood", 1))
    errors = evaluation_child(triple.repo, "validate")["errors"]
    assert errors and any("SHA-256 mismatch" in e or "comparison" in e for e in errors)


def test_synthetic_end_to_end_rejects_a_forged_comparison(triple) -> None:
    target, _ = write_comparison(triple.repo, triple.paths)
    assert evaluation_child(triple.repo, "publish")["errors"] == []
    forged = json.loads(target.read_bytes())
    forged["decision"]["decision"] = "HYBRID_RERANK_BEST_MEASURED"
    target.write_bytes(integrity.canonical_bytes(forged))
    assert any("comparison" in e for e in evaluation_child(triple.repo, "validate")["errors"])


def test_a_draft_protocol_blocks_the_synthetic_gate(triple) -> None:
    write_comparison(triple.repo, triple.paths)
    assert evaluation_child(triple.repo, "publish")["errors"] == []
    triple.repo.write(integrity.PROTOCOL, PROTOCOL_TEXT.format(status="DRAFT"))
    assert any("FROZEN" in e for e in evaluation_child(triple.repo, "validate")["errors"])


def test_the_m44_tooling_is_unchanged_by_the_runner() -> None:
    comparison_m44 = read(REPO / "evaluation/results/p2-comparison-73547235.json")
    hybrid = read(REPO / "evaluation/results/p2-hybrid-kanana-c0-73547235.json")
    sha = integrity.sha256_bytes
    assert sha((REPO / "scripts/phase2_comparison.py").read_bytes()) == comparison_m44["orchestration"]["sha256"]
    assert sha((REPO / "scripts/phase2_runner.py").read_bytes()) == hybrid["orchestration"]["sha256"]
