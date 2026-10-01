"""Phase 2 final method runner — one of DENSE / HYBRID / HYBRID_RERANK (M4-7).

Owner protocol: docs/evaluation/phase2-final-retrieval-benchmark-protocol.md. This is the
only code that executes a final method run and writes a `phase2-final-method-run-v1`
result. One invocation runs exactly one method in one fresh process (protocol §10); there
is no mode that runs the three in a row.

The runner is an orchestration, measurement and recording owner. It does not retrieve,
fuse, score or rerank. Every method runs the production objects the composition root
assembles (`build_stack(Settings(retrieval_mode=...))` with the production
`RetrievalService`, `InMemoryExactSearchIndex`, `InMemoryBm25Index`,
`PublicationHybridReader`, `ReciprocalRankFusionPolicy` and, for HYBRID_RERANK, the
production `TransformersBgeReranker` loaded by `build_reranker`). Metrics come from the
one Phase 1 implementation (`scripts.stage2_metrics`). The artifact is built by
`scripts.phase2_final_integrity.build_computation` / `build_run`, the same module that
verifies it, so the builder and the verifier are one schema.

Rerank trace (protocol §5.3). The production service does not return the candidates it
reranked, and this task does not change production code. The runner observes them
instead, from the actual execution: a pass-through `RecordingReranker` is injected at the
documented `build_stack(reranker=...)` port and records the passages the service sent to
the reranker (fused order) and the raw scores the production adapter returned. The fused
document order and RRF scores come from the production fusion policy applied to the
production legs. Nothing is recomputed: the two observations are cross-checked against
the production result (representative passage text and reranker score of every candidate),
and any disagreement stops the run. The recorder is a one-call pass-through on the
reranker port; it records only during the trace pass.

Canonical gates, all fail-closed and none bypassable (there is no flag that skips one):
  - the protocol file is read now; its `Status` must be `FROZEN`. A DRAFT protocol runs
    nothing canonical. Its SHA-256 is computed from those bytes, never held as a constant
  - clean tracked source at start and, unchanged, just before the artifact is written
  - protocol, Golden, corpus, Phase 1 plan/reference and the lock are tracked; the git-ignored derived
    inputs (C0 payload, P0 text, raw sources) are pinned by SHA-256 and equal protocol §4
  - the ADR-001 §4.5 reference hardware and no other GPU compute process
  - code constants, the embedding candidate and the reranker equal the protocol's values
  - the run is chained to its predecessor (DENSE → HYBRID → HYBRID_RERANK) by exact bytes;
    an M4-4 artifact is not a predecessor
  - the artifact verifies (`integrity.verify_run`) before it is published, and is
    published by an atomic no-overwrite write

A failed canonical run writes nothing. Quarantine of a failed series is the owner of
`phase2_final_integrity.rejected_series` (tombstones are committed records); the runner
only refuses a quarantined revision. A rerun is FULL (protocol §13): never a partial.

Run (application runtime, not .venv-stage1):
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_final_runner \\
        --method DENSE --device cuda --canonical
    ... --method HYBRID --device cuda --canonical --after evaluation/results/p2-final-dense-kanana-c0-<rev8>.json
    ... --method HYBRID_RERANK --device cuda --canonical --after evaluation/results/p2-final-hybrid-kanana-c0-<rev8>.json
"""

from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from scripts import golden_tools
from scripts import phase2_final_integrity as integrity
from scripts import phase2_runner as m44  # pure helpers and the M4-4 constants; never modified
from scripts import stage2_metrics as metrics

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "evaluation/results"
DENSE, HYBRID, HYBRID_RERANK = integrity.DENSE, integrity.HYBRID, integrity.HYBRID_RERANK
METHODS = integrity.METHODS
K_VALUES = integrity.K_VALUES
K_MAX = integrity.K_MAX
SERIES_ID = integrity.SERIES_ID
DEPENDENCY_LOCK = "uv.lock"

# Protocol §8.2: which boundaries are bracketed by a CUDA synchronize. Host-only work
# (NumPy search, BM25, RRF) is not synchronized; every call that can queue GPU kernels is.
SYNC_BOUNDARIES = {"query_embedding": True, "dense_search": False, "legs_read": False, "sparse_leg": False,
                   "fusion": False, "rerank": True, "retrieval": True}


class FinalRunError(RuntimeError):
    """A frozen input, constant, gate or invariant differs from the protocol."""


def require(condition, message):
    if not condition:
        raise FinalRunError(message)


sha256_bytes = integrity.sha256_bytes
canonical_bytes = integrity.canonical_bytes


# ----------------------------------------------------------------- git, tracked

def git(root: Path, *args: str, text: bool = True):
    result = subprocess.run(["git", *args], cwd=root, capture_output=True, text=text)
    if result.returncode != 0:
        error = result.stderr if text else result.stderr.decode("utf-8", "replace")
        raise FinalRunError(f"git {' '.join(args)} failed: {error.strip()}")
    return result.stdout


def require_tracked(root: Path, paths) -> None:
    """Protocol §11.2: every required benchmark input is a tracked file, not a local leftover."""
    for path in paths:
        tracked = subprocess.run(["git", "ls-files", "--error-unmatch", "--", path], cwd=root,
                                 capture_output=True).returncode == 0
        require(tracked, f"{path} is not tracked by Git; a canonical run needs committed inputs")


# Derived document content kept out of Git on purpose (`.gitignore`: C0 chunks, P0 text, raw/). It is
# pinned by SHA-256 instead (`integrity.FROZEN_INPUTS`, the frozen C0 payload check, the P0 parse report).
GIT_IGNORED_FROZEN_INPUTS = ("c0_payload",)


def required_tracked_paths() -> list[str]:
    """The inputs a canonical run needs committed: protocol, Golden, corpus, Phase 1 plan and reference, lock."""
    inputs = [value["path"] for name, value in integrity.FROZEN_INPUTS.items()
              if name not in GIT_IGNORED_FROZEN_INPUTS]
    return sorted({integrity.PROTOCOL, DEPENDENCY_LOCK, *inputs,
                   str(Path(integrity.FROZEN_INPUTS["corpus"]["path"]).parent / "corpus-scope.yaml")})


# ------------------------------------------------------ source snapshot (M4-4 §11.1.1)

SNAPSHOT_FINGERPRINT = m44.SNAPSHOT_FINGERPRINT


def _entries(output: str) -> list[str]:
    return sorted(entry for entry in output.split("\0") if entry)


def _file_identity(root: Path, path: str) -> str:
    target = root / path
    if target.is_symlink():
        return "symlink:" + os.readlink(target)
    return sha256_bytes(target.read_bytes())


def source_snapshot(root: Path = ROOT) -> dict:
    """HEAD, tracked, staged and untracked state of `root`.

    Same semantics as `scripts.phase2_runner.source_snapshot`, over an explicit root so
    it can be tested on a throwaway repository. Only untracked files matching the
    allowed-output patterns are left out of the fingerprint.
    """
    diff = ("--no-ext-diff", "--no-textconv", "--binary")
    untracked, allowed = [], []
    for path in _entries(git(root, "ls-files", "--others", "--exclude-standard", "-z")):
        (allowed if integrity.is_allowed_output(path) else untracked).append(path)
    return {
        "head": git(root, "rev-parse", "HEAD").strip(),
        "tracked": {"paths": _entries(git(root, "diff", "--name-only", "-z")),
                    "diff_sha256": sha256_bytes(git(root, "diff", *diff, text=False))},
        "staged": {"paths": _entries(git(root, "diff", "--cached", "--name-only", "-z")),
                   "diff_sha256": sha256_bytes(git(root, "diff", "--cached", *diff, text=False))},
        "untracked": [[path, _file_identity(root, path)] for path in untracked],
        "allowed_outputs_present": allowed,
    }


def fingerprint(snapshot: dict) -> dict:
    return {key: snapshot[key] for key in SNAPSHOT_FINGERPRINT}


def snapshot_is_clean(snapshot: dict) -> bool:
    return not (snapshot["tracked"]["paths"] or snapshot["staged"]["paths"] or snapshot["untracked"])


def verify_snapshot_unchanged(root: Path, start: dict) -> dict:
    now = source_snapshot(root)
    changed = [key for key in SNAPSHOT_FINGERPRINT if start[key] != now[key]]
    require(not changed, f"source tree changed during the run ({', '.join(changed)}); refusing to publish")
    return now


def provenance(snapshot: dict, canonical: bool) -> dict:
    dirty = not snapshot_is_clean(snapshot)
    if canonical:
        require(not dirty, "canonical run refused: the working tree has uncommitted source changes")
    return {"source_revision": snapshot["head"], "working_tree_dirty": dirty,
            "source_snapshot": fingerprint(snapshot),
            "allowed_output_patterns": list(integrity.ALLOWED_OUTPUT_PATTERNS),
            "observed_at": datetime.now(timezone.utc).isoformat()}


# --------------------------------------------------------------- protocol gate


def protocol_gate(root: Path, canonical: bool) -> dict:
    """Protocol identity from the bytes on disk; a canonical run needs it FROZEN and committed."""
    identity = integrity.protocol_identity(root)
    if canonical:
        require(identity["status"] == "FROZEN",
                f"canonical run refused: {integrity.PROTOCOL} Status is {identity['status']}, not FROZEN")
        require(identity["version"] == integrity.PROTOCOL_VERSION,
                f"protocol version {identity['version']} is not {integrity.PROTOCOL_VERSION}")
        require_tracked(root, required_tracked_paths())
    return identity


# ------------------------------------------------------------ predecessor chain


def expected_result(root: Path, method: str, revision: str) -> Path:
    return Path(root) / "evaluation/results" / f"{integrity.run_id_for(method, revision)}.json"


def execution_record(method: str, after, canonical: bool, snapshot: dict, root: Path = ROOT) -> tuple[dict, dict | None]:
    """Protocol §10: a run names the exact bytes of the run it follows.

    Returns the `execution` record and the verified predecessor artifact. The predecessor
    is read through the final verifier, so an M4-4 artifact (another schema) is refused,
    and the file name is never trusted: method, class, series, source snapshot, seals and
    guard are all checked.
    """
    index = METHODS.index(method)
    record = {"series_id": SERIES_ID, "method_order": list(METHODS), "position": index + 1, "predecessor": None}
    if index == 0:
        require(after is None, "DENSE runs first; it takes no --after")
        return record, None
    previous = METHODS[index - 1]
    if after is None:
        require(not canonical, f"a canonical {method} run requires --after <canonical {previous} result>")
        return record, None
    path = Path(after)
    data = path.read_bytes()
    try:
        predecessor = integrity.verify_run(data, "predecessor")
    except integrity.IntegrityError as exc:
        raise FinalRunError(f"the predecessor is not a valid final method run: {exc}") from exc
    require(predecessor["method"] == previous, f"the predecessor is a {predecessor['method']} run, not {previous}")
    require(predecessor["run_class"] == ("CANONICAL" if canonical else "DIAGNOSTIC"),
            "the predecessor's run class differs from this run's")
    require(predecessor["computation"]["benchmark_series_id"] == SERIES_ID
            and predecessor["execution"]["series_id"] == SERIES_ID, "the predecessor belongs to another series")
    require(predecessor["provenance"]["source_snapshot"] == fingerprint(snapshot),
            "the predecessor ran on a different source snapshot")
    if canonical:
        expected = expected_result(root, previous, snapshot["head"])
        require(path.resolve() == expected.resolve(), f"the canonical predecessor must be {expected}")
        require(predecessor["environment_guard"]["passed"] is True, "the predecessor did not pass the environment guard")
    record["predecessor"] = integrity.run_identity(integrity.path_label(path, root), data, predecessor)
    return record, predecessor


def check_against_predecessor(predecessor: dict, computation: dict, environment: dict, canonical: bool) -> None:
    """Everything but the method must equal the predecessor's (protocol §4, as `compare` will check)."""
    from scripts import phase2_final_comparison as comparison

    other = predecessor["computation"]
    differing = [f for f in comparison.SHARED_COMPUTATION if other[f] != computation[f]]
    require(not differing, f"this run differs from its predecessor beyond the method: {differing}")
    if canonical:
        env_diff = [f for f in comparison.SHARED_ENVIRONMENT if predecessor["environment"].get(f) != environment.get(f)]
        require(not env_diff, f"this run's environment differs from its predecessor's: {env_diff}")


# ----------------------------------------------------------- reranker observer


class RecordingReranker:
    """A pass-through `RerankerPort` that records what the production adapter was given and returned.

    Injected at `build_stack(reranker=...)`. It adds no behaviour: `score` returns the inner
    adapter's value unchanged, and while `recording` is off it records nothing.
    """

    def __init__(self, inner):
        self.inner = inner
        self.recording = False
        self.calls: list[tuple[str, tuple, tuple]] = []

    def score(self, query, passages):
        scores = self.inner.score(query, passages)
        if self.recording:
            self.calls.append((query, tuple(passages), tuple(scores)))
        return scores

    def observe(self):
        """Context for one traced retrieval: returns the recorded calls afterwards."""
        return _Observation(self)


class _Observation:
    def __init__(self, recorder):
        self._recorder = recorder
        self.calls: list = []

    def __enter__(self):
        self._recorder.calls = []
        self._recorder.recording = True
        return self

    def __exit__(self, *exc):
        self._recorder.recording = False
        self.calls = list(self._recorder.calls)
        self._recorder.calls = []
        return False


# ---------------------------------------------------------------------- backend


@dataclass
class Runtime:
    """What a loaded process hands the generic run: the assembled production stack and its cold timings."""

    stack: object
    components: dict
    candidate_config: dict
    cold: dict
    order: list
    indexed_document_ids: list
    chunk_check: dict
    recorder: RecordingReranker | None = None
    controls: dict = field(default_factory=dict)


class Backend:
    """Everything environment-specific. The real one needs a GPU, the corpus package and the models."""

    def load_inputs(self) -> dict: raise NotImplementedError
    def check_code_constants(self) -> dict: raise NotImplementedError
    def reranker_constants(self) -> dict: raise NotImplementedError
    def git_blob(self, path: str) -> str: raise NotImplementedError
    def reference_profile(self) -> dict: raise NotImplementedError
    def observe_hardware(self) -> dict: raise NotImplementedError
    def hardware_mismatches(self, device, observed, profile) -> list: raise NotImplementedError
    def gpu_snapshot(self): raise NotImplementedError
    def clock(self, device): raise NotImplementedError
    def build_runtime(self, method, device, cache_dir, inputs, clock) -> Runtime: raise NotImplementedError
    def resources(self, device) -> tuple: raise NotImplementedError
    def environment(self, device, gpu_at_start) -> dict: raise NotImplementedError


def _qualname(value) -> str:
    kind = type(value)
    return f"{kind.__module__}:{kind.__qualname__}"


def inspect_components(stack, method: str, recorder: RecordingReranker | None = None, *,
                       adapter=None, reranker_class=None) -> dict:
    """Protocol §3: the assembled objects are the production classes and values.

    DENSE builds no sparse index, fusion or reranker; HYBRID no reranker; HYBRID_RERANK the
    production adapter behind the recorder. `adapter` / `reranker_class` default to the
    production adapter module and class.
    """
    from dask.ai.retrieval.rrf import ReciprocalRankFusionPolicy
    from dask.ai.retrieval.service import RetrievalService
    from dask.infrastructure.search.bm25 import InMemoryBm25Index
    from dask.infrastructure.search.hybrid_read import PublicationHybridReader
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    retrieval = stack.retrieval
    require(type(retrieval) is RetrievalService, "retrieval is not the production RetrievalService")
    require(retrieval.mode.value == method, f"assembled mode {retrieval.mode.value} is not {method}")
    require(type(stack.search_index) is InMemoryExactSearchIndex, "the dense index is not the production S0 index")
    hybrid = retrieval._hybrid
    record = {"mode": retrieval.mode.value, "retrieval_service": _qualname(retrieval),
              "dense_index": _qualname(stack.search_index), "embedding": _qualname(stack.embedding),
              "parser": _qualname(stack.parser), "embedding_candidate": stack.candidate.candidate_id}
    if method == DENSE:
        require(hybrid is None and stack.sparse_index is None and recorder is None,
                "a DENSE stack must hold no sparse index, reader, fusion or reranker")
        record.update(sparse_index=None, hybrid_reader=None, fusion=None, fusion_id=None,
                      candidate_depth=None, reranker=None)
        return record
    require(hybrid is not None, f"a {method} stack has no hybrid components")
    require(type(hybrid.legs) is PublicationHybridReader, "legs are not the production reader")
    require(type(hybrid.fusion) is ReciprocalRankFusionPolicy, "fusion is not the production RRF")
    require(type(stack.sparse_index) is InMemoryBm25Index, "sparse index is not the production BM25")
    frozen = integrity.FROZEN_HYBRID
    require(hybrid.fusion.fusion_id == frozen["fusion_id"] and hybrid.fusion.k == frozen["rrf_k"],
            "fusion constant differs from protocol §5")
    require(hybrid.candidate_depth == frozen["candidate_depth"], "candidate_depth differs from protocol §5")
    require(stack.sparse_index.publication is stack.search_index.publication,
            "dense and sparse indexes do not share one publication cell")
    require(hybrid.legs._dense is stack.search_index and hybrid.legs._sparse is stack.sparse_index,
            "the hybrid reader does not read the stack's own indexes")
    record.update(sparse_index=_qualname(stack.sparse_index), hybrid_reader=_qualname(hybrid.legs),
                  fusion=_qualname(hybrid.fusion), fusion_id=hybrid.fusion.fusion_id,
                  candidate_depth=hybrid.candidate_depth, reranker=None)
    if method == HYBRID:
        require(hybrid.reranker is None and recorder is None, "a HYBRID stack must hold no reranker")
        return record
    if adapter is None:
        from dask.infrastructure.reranking import transformers_bge as adapter
    if reranker_class is None:
        reranker_class = adapter.TransformersBgeReranker
    require(recorder is not None and hybrid.reranker is recorder, "the stack's reranker is not the recorded one")
    require(type(recorder.inner) is reranker_class, "the stack's reranker is not the production adapter")
    record["reranker"] = {"class": f"{adapter.__name__}:{type(recorder.inner).__qualname__}",
                          "model": adapter.MODEL_ID, "revision": adapter.MODEL_REVISION,
                          "device": recorder.inner.device, "dtype": adapter.DTYPE,
                          "max_pair_tokens": adapter.MAX_LENGTH}
    record["reranker_observer"] = {"implementation": f"{__name__}:RecordingReranker",
                                   "behaviour": "pass-through; records only during the trace pass"}
    return record


def reranker_record(method: str, adapter, blob: str, settings_local_files_only: bool) -> dict | None:
    """Run Manifest §4.5.2 record, from the adapter's own constants (nothing is copied from the protocol)."""
    if method != HYBRID_RERANK:
        return None
    frozen = integrity.FROZEN_RERANKER
    return {"reranker_id": frozen["reranker_id"], "provider": frozen["provider"], "model": adapter["model"],
            "revision": adapter["revision"], "implementation": adapter["implementation"], "version": blob,
            "config": {"dtype": adapter["dtype"], "device": adapter["device"],
                       "max_pair_tokens": adapter["max_pair_tokens"], "truncation": False,
                       "trust_remote_code": False, "local_files_only": settings_local_files_only,
                       "score_semantics": frozen["config"]["score_semantics"],
                       "input_semantics": frozen["config"]["input_semantics"]}}


def retrieval_record(method: str, backend: Backend, adapter: dict | None) -> dict:
    """Run Manifest §4.5.1 / §4.5.2 retrieval record; hybrid-only fields are null for DENSE."""
    f = integrity.FROZEN_HYBRID
    record = {"method": method, "k_values": list(K_VALUES), "k_max": K_MAX, "candidate_depth": None,
              "sparse": None, "fusion": None, "reranker": None}
    if method != DENSE:
        record.update(
            candidate_depth=f["candidate_depth"],
            sparse={"scoring_id": f["scoring_id"], "tokenizer_id": f["tokenizer_id"],
                    "implementation": "dask.infrastructure.search.bm25:InMemoryBm25Index",
                    "version": backend.git_blob("src/dask/infrastructure/search/bm25.py"),
                    "config": {"k1": f["k1"], "b": f["b"], "idf": "ln(1 + (N - df + 0.5) / (df + 0.5))",
                               "unit": "C0 chunk; document score = max chunk score",
                               "tokenizer_implementation": "dask.infrastructure.search.tokenizer:tokenize",
                               "tokenizer_version": backend.git_blob("src/dask/infrastructure/search/tokenizer.py")}},
            fusion={"fusion_id": f["fusion_id"], "implementation": "dask.ai.retrieval.rrf:ReciprocalRankFusionPolicy",
                    "version": backend.git_blob("src/dask/ai/retrieval/rrf.py"),
                    "config": {"k": f["rrf_k"], "rank_base": 1, "ordering": "fused score desc, document_id asc"}})
    if method == HYBRID_RERANK:
        record["reranker"] = reranker_record(
            method, adapter, backend.git_blob("src/dask/infrastructure/reranking/transformers_bge.py"), True)
    return record


def check_reranker_constants(adapter: dict) -> None:
    """The production adapter's constants equal protocol §5.2, before a model is loaded."""
    frozen = integrity.FROZEN_RERANKER
    expected = {"model": frozen["model"], "revision": frozen["revision"], "implementation": frozen["implementation"],
                "dtype": frozen["config"]["dtype"], "device": frozen["config"]["device"],
                "max_pair_tokens": frozen["config"]["max_pair_tokens"]}
    differing = sorted(k for k in expected if adapter.get(k) != expected[k]
                       or type(adapter.get(k)) is not type(expected[k]))
    require(not differing, f"the production reranker differs from protocol §5.2: {differing}")


# --------------------------------------------------------------------- analysis


def _rows(candidates) -> list[dict]:
    return [{"document_id": c.document_id, "chunk_id": c.chunk_id, "score": c.score} for c in candidates]


def _evidence_rows(result) -> list[dict]:
    return [{"document_id": e.document_id, "chunk_id": e.chunk_id, "score": e.retrieval_score}
            for e in result.evidence]


def observe_rerank(item_id: str, text: str, runtime: Runtime, context, depth: int) -> tuple[list, dict, dict]:
    """The reranking trace of one query, taken from the production execution.

    One traced `retrieve(top_k=candidate_depth)` returns every reranked candidate with its
    representative passage and raw score; the recorder holds what the reranker was sent
    (fused order) and returned; the production fusion over the production legs gives the
    fused document order and RRF scores. All three must agree.
    """
    retrieval, hybrid, recorder = runtime.stack.retrieval, runtime.stack.retrieval._hybrid, runtime.recorder
    with recorder.observe() as seen:
        result = retrieval.retrieve(context(text), top_k=depth)
    require(len(seen.calls) == 1, f"{item_id}: the reranker was called {len(seen.calls)} times, not once")
    query, passages, scores = seen.calls[0]
    evidence = {e.document_id: e for e in result.evidence}
    require(len(evidence) == len(result.evidence), f"{item_id}: a document is ranked twice")
    read = hybrid.legs.read(runtime.stack.embedding.embed_query(text), text, top_k=depth)
    from dask.ai.retrieval.fusion import RankedCandidates
    from dask.ai.retrieval.service import DENSE_RETRIEVER, SPARSE_RETRIEVER

    fused = tuple(hybrid.fusion.fuse((RankedCandidates(DENSE_RETRIEVER, tuple(read.dense)),
                                      RankedCandidates(SPARSE_RETRIEVER, tuple(read.sparse))), limit=depth))
    require(query == text and len(passages) == len(scores) == len(fused) == len(evidence),
            f"{item_id}: the reranker input does not match the fused candidates")
    require(set(evidence) == {row.document_id for row in fused},
            f"{item_id}: the reranked documents are not the fused candidates")
    order = {e.document_id: rank for rank, e in enumerate(result.evidence, 1)}
    rows = []
    for index, row in enumerate(fused):
        e = evidence[row.document_id]
        require(e.content == passages[index] and e.retrieval_score == scores[index],
                f"{item_id}: candidate {row.document_id} at fused rank {index + 1} is not what the reranker "
                "was sent and returned")
        rows.append({"document_id": row.document_id, "chunk_id": e.chunk_id, "fused_rank": index + 1,
                     "fused_score": float(row.score), "rerank_score": float(scores[index]),
                     "rerank_rank": order[row.document_id],
                     "passage_sha256": sha256_bytes(e.content.encode("utf-8"))})
    final = _evidence_rows(result)
    return rows, {"dense": _rows(read.dense), "sparse": _rows(read.sparse)}, {"final": final,
                                                                               "passages": list(passages)}


def serialize_latency(samples: list, method: str) -> dict:
    """Warm summaries from the raw samples, in the layout `verify_run` recomputes them in."""
    expected = integrity.WARM_BOUNDARIES[method]
    return {boundary: {("none" if k is None else str(k)): integrity.summarize_ms(
        [s["ns"] for s in samples if s["boundary"] == boundary and s["k"] == k]) for k in ks}
        for boundary, ks in expected.items()}


# -------------------------------------------------------------------------- run


def run(method: str, backend: Backend, *, device: str, canonical: bool, snapshot: dict, root: Path = ROOT,
        after=None, cache_dir: str | None = None) -> dict:
    """One method, one process: gates → load → quality → trace → latency → sealed-ready artifact."""
    require(method in METHODS, f"method must be one of {METHODS}")
    protocol = protocol_gate(root, canonical)
    prov = provenance(snapshot, canonical)
    revision = prov["source_revision"]
    if canonical:
        integrity.require_admissible(revision, SERIES_ID, root)
    execution, predecessor = execution_record(method, after, canonical, snapshot, root)
    inputs = backend.load_inputs()
    inputs["identities"]["protocol"] = {"path": protocol["path"], "sha256": protocol["sha256"]}
    constants = backend.check_code_constants()
    adapter = backend.reranker_constants() if method == HYBRID_RERANK else None
    if adapter is not None:
        check_reranker_constants(adapter)
    if predecessor is not None:
        require(predecessor["computation"]["inputs"] == inputs["identities"]
                and predecessor["computation"]["protocol"]["sha256"] == protocol["sha256"],
                "this run's protocol or frozen inputs differ from its predecessor's")

    profile = backend.reference_profile()
    observed = backend.observe_hardware()
    mismatches = backend.hardware_mismatches(device, observed, profile)
    gpu_at_start = backend.gpu_snapshot() if device == "cuda" else None
    others_at_start = m44.other_gpu_processes(gpu_at_start, os.getpid()) if device == "cuda" else None
    if canonical:
        require(not mismatches, f"not the reference environment: {mismatches}")
        require(others_at_start == [], f"GPU policy: {m44.GPU_POLICY}; found {others_at_start}")

    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext

    no_context = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
    context = lambda text: QueryContext(text, no_context)  # noqa: E731
    clock = backend.clock(device)
    runtime = backend.build_runtime(method, device, cache_dir, inputs, clock)
    candidate_guard = m44.check_candidate(runtime.candidate_config, inputs["reference"]["candidate"])
    chunk_check = runtime.chunk_check
    order, cold = list(runtime.order), dict(runtime.cold)

    indexed_ids = sorted(runtime.indexed_document_ids)
    require(indexed_ids == inputs["corpus_document_ids"], "indexed documents differ from the corpus")
    eligibility = [{"document_id": d, "eligible": True, "reason_code": None, "detail": None} for d in indexed_ids]
    items, excluded = m44.partition(inputs["items"], set(indexed_ids))
    reference_evaluation = inputs["reference"]["evaluation"]
    require([i["id"] for i in items] == reference_evaluation["evaluable_item_ids"]
            and excluded == reference_evaluation["excluded_items"],
            "the evaluable partition differs from the Phase 1 reference")
    queries = [(item["id"], item["query"]) for item in items]
    stack = runtime.stack
    retrieval = stack.retrieval
    hybrid = retrieval._hybrid
    depth = integrity.FROZEN_HYBRID["candidate_depth"]
    reranks = method == HYBRID_RERANK

    first_ns, _ = clock.time(lambda: retrieval.retrieve(context(queries[0][1]), top_k=max(K_VALUES)))
    cold["first_retrieval_after_ready"] = first_ns
    order.append("first_retrieval_after_ready")

    # Quality pass (protocol §6): one K_max retrieval per item is the document ranking.
    ranked, legs, trace_rows, passages = {}, {}, {}, {}
    for item_id, text in queries:
        result = retrieval.retrieve(context(text), top_k=K_MAX)
        require(result.trace.strategy == method, f"{item_id}: trace strategy {result.trace.strategy}")
        ranked[item_id] = _evidence_rows(result)
        require(len(ranked[item_id]) == K_MAX, f"{item_id}: ranking holds {len(ranked[item_id])} documents, "
                                               f"not K_max={K_MAX}")
        if reranks:
            rows, leg, observed_final = observe_rerank(item_id, text, runtime, context, depth)
            trace_rows[item_id], legs[item_id], passages[item_id] = rows, leg, observed_final["passages"]
            # The traced depth-N call and the K_max call are the same production execution.
            require(observed_final["final"][:K_MAX] == ranked[item_id],
                    f"{item_id}: the traced reranking differs from the K_max ranking (not deterministic)")
        elif hybrid is not None:
            read = hybrid.legs.read(stack.embedding.embed_query(text), text, top_k=hybrid.candidate_depth)
            legs[item_id] = {"dense": _rows(read.dense), "sparse": _rows(read.sparse)}
            fused = {row["document_id"] for row in ranked[item_id]}
            require(fused <= {r["document_id"] for leg in legs[item_id].values() for r in leg},
                    f"{item_id}: a fused document came from no leg")
    order.append("quality_pass")
    rankings = {item: [row["document_id"] for row in rows] for item, rows in ranked.items()}
    if method == DENSE:
        fidelity = {"final_ranking": m44.check_phase1_fidelity(method, rankings, inputs["reference"])}
    else:
        fidelity = {"dense_leg": m44.check_phase1_fidelity(
            f"{method} dense leg", {i: [r["document_id"] for r in leg["dense"]] for i, leg in legs.items()},
            inputs["reference"])}
    scores = metrics.evaluate(items, rankings, parsed_texts=inputs["p0_texts"], k_values=K_VALUES)

    # Latency passes (protocol §8). Warm-up results are never recorded.
    samples: list[dict] = []
    mismatched: set = set()

    def timed(boundary, fn):
        return clock.time(fn, sync=SYNC_BOUNDARIES[boundary])

    def one_pass(pass_index: int, record: bool) -> None:
        for item_id, text in queries:
            a_ns, vector = timed("query_embedding", lambda: stack.embedding.embed_query(text))
            parts = []
            if hybrid is None:
                for k in K_VALUES:
                    ns, _ = timed("dense_search", lambda k=k: stack.search_index.search(vector, top_k=k))
                    parts.append(("dense_search", k, ns))
            else:
                from dask.ai.retrieval.fusion import RankedCandidates
                from dask.ai.retrieval.service import DENSE_RETRIEVER, SPARSE_RETRIEVER

                ns, read = timed("legs_read", lambda: hybrid.legs.read(vector, text, top_k=hybrid.candidate_depth))
                parts.append(("legs_read", None, ns))
                generations = stack.search_index.publication.current
                ns, _ = timed("sparse_leg", lambda: stack.sparse_index.search_generation(
                    generations, text, top_k=hybrid.candidate_depth))
                parts.append(("sparse_leg", None, ns))
                pair = (RankedCandidates(DENSE_RETRIEVER, tuple(read.dense)),
                        RankedCandidates(SPARSE_RETRIEVER, tuple(read.sparse)))
                ns, _ = timed("fusion", lambda: hybrid.fusion.fuse(pair, limit=hybrid.candidate_depth))
                parts.append(("fusion", None, ns))
                if reranks:
                    # The inner production adapter, on the passages the service sent it; the
                    # passage list is prepared outside the timer.
                    ns, _ = timed("rerank", lambda: runtime.recorder.inner.score(text, passages[item_id]))
                    parts.append(("rerank", None, ns))
            for k in K_VALUES:
                ns, result = timed("retrieval", lambda k=k: retrieval.retrieve(context(text), top_k=k))
                parts.append(("retrieval", k, ns))
                got = [(e.document_id, e.chunk_id) for e in result.evidence]
                if got != [(row["document_id"], row["chunk_id"]) for row in ranked[item_id][:k]]:
                    mismatched.add((item_id, k))
            if record:
                samples.append({"pass": pass_index, "item_id": item_id, "boundary": "query_embedding",
                                "k": None, "ns": a_ns})
                samples.extend({"pass": pass_index, "item_id": item_id, "boundary": b, "k": k, "ns": ns}
                               for b, k, ns in parts)

    for p in range(integrity.WARMUP_PASSES):
        one_pass(p, record=False)
    order.append("warmup")
    for p in range(integrity.MEASURED_PASSES):
        one_pass(p, record=True)
    order.append("measured")
    require(not mismatched, f"measured results are not the K_max ranking's prefixes (document, chunk): "
                            f"{sorted(mismatched)[:5]}")

    peak_rss, cuda_peak, others_after = backend.resources(device)
    env = backend.environment(device, gpu_at_start)
    order.append("environment_metadata")
    if env.get("accelerator") != profile["accelerator"]:
        mismatches.append(f"device used is {env.get('accelerator')!r}, not {profile['accelerator']!r}")
    gpu_passed = others_at_start == [] and others_after == []
    if canonical:
        require(not mismatches, f"not the reference environment: {mismatches}")
        require(gpu_passed, f"GPU policy: {m44.GPU_POLICY}; after measurement {others_after}")

    candidate = stack.candidate
    serialized = m44.serialize_metrics(scores)
    computation = integrity.build_computation(
        protocol={"path": protocol["path"], "version": protocol["version"], "sha256": protocol["sha256"]},
        inputs=inputs["identities"],
        candidate={"candidate_id": candidate.candidate_id, "provider": "local", "model": candidate.model,
                   "version": candidate.revision, "config": asdict(candidate)},
        candidate_guard=candidate_guard,
        controls=runtime.controls,
        retrieval=retrieval_record(method, backend, adapter),
        code_constants=constants,
        components=runtime.components,
        chunks=chunk_check,
        evaluation={"evaluable_item_ids": [i["id"] for i in items], "evaluable_item_count": len(items),
                    "excluded_items": excluded, "document_eligibility": eligibility},
        queries={item_id: {"sha256": sha256_bytes(text.encode("utf-8"))} for item_id, text in queries},
        rankings=ranked,
        legs=legs if hybrid is not None else None,
        reranking={"input_semantics": "query + representative passage", "candidate_depth": depth,
                   "per_item": trace_rows} if reranks else None,
        phase1_fidelity=fidelity,
        k_boundary_ties=m44.k_boundary_ties(ranked, K_VALUES),
        metrics=serialized,
    )
    # The recorded rankings alone must reproduce the recorded metrics.
    again = m44.serialize_metrics(metrics.evaluate(items, {i: [r["document_id"] for r in rows]
                                                           for i, rows in computation["rankings"].items()},
                                                   parsed_texts=inputs["p0_texts"], k_values=K_VALUES))
    require(again == computation["metrics"], "the recorded rankings do not reproduce the recorded metrics")
    if predecessor is not None:
        check_against_predecessor(predecessor, computation, env, canonical)
    latency = {
        "protocol": integrity.latency_protocol_record(),
        "phase_order": order,
        "cold_ns": cold,
        "warm": serialize_latency(samples, method),
        "raw_samples": samples,
        "resources": {"host_rss_process_peak_bytes": peak_rss, "cuda_peak_allocated_bytes": cuda_peak},
    }
    return integrity.build_run(
        method=method, run_class="CANONICAL" if canonical else "DIAGNOSTIC", computation=computation,
        execution=execution,
        environment_guard={"reference_profile": profile, "observed_before_run": observed,
                           "mismatches": mismatches, "gpu_policy": m44.GPU_POLICY,
                           "other_gpu_processes_at_start": others_at_start,
                           "other_gpu_processes_after_measurement": others_after,
                           "passed": not mismatches and gpu_passed},
        latency=latency,
        orchestration={"implementation": "scripts.phase2_final_runner:run", "path": "scripts/phase2_final_runner.py",
                       "sha256": sha256_bytes(Path(__file__).read_bytes()),
                       "reuses": {"path": "scripts/phase2_runner.py",
                                  "sha256": sha256_bytes(Path(m44.__file__).read_bytes())}},
        environment=env,
        provenance=prov,
    )


# ------------------------------------------------------------------------ output


def destination(path: Path, method: str, revision: str, canonical: bool, root: Path = ROOT) -> Path:
    """A canonical result lives at its one name; a diagnostic one never inside evaluation/results/."""
    resolved = Path(path).resolve()
    results = (Path(root) / "evaluation/results").resolve()
    if canonical:
        expected = expected_result(root, method, revision).resolve()
        require(resolved == expected, f"a canonical {method} result lives at {expected}")
        require(integrity.is_allowed_output(integrity.path_label(resolved, root)), "not an allowed output path")
    else:
        require(not resolved.is_relative_to(results),
                "a diagnostic run must not write into evaluation/results/")
    if resolved.exists():
        raise FileExistsError(resolved)
    return resolved


def execute(method: str, backend: Backend, *, device: str, canonical: bool, target: Path, root: Path = ROOT,
            after=None, cache_dir: str | None = None) -> tuple[dict, str]:
    """Snapshot → run → re-verify the snapshot → seal → verify → publish.

    Nothing is written before the artifact verifies as the final verifier would read it,
    so a failure at any step leaves no result file.
    """
    require(method in METHODS, f"method must be one of {METHODS}")
    snapshot = source_snapshot(root)
    destination(target, method, snapshot["head"], canonical, root)  # refuse before any costly work
    if canonical:
        require(snapshot_is_clean(snapshot), "canonical run refused: the working tree has uncommitted source changes")
    artifact = run(method, backend, device=device, canonical=canonical, snapshot=snapshot, root=root,
                   after=after, cache_dir=cache_dir)
    verify_snapshot_unchanged(root, snapshot)
    artifact["provenance"]["source_snapshot_reverified_before_publish"] = True
    sealed = integrity.seal_run(artifact)
    data = canonical_bytes(sealed)
    try:
        integrity.verify_run(data, "sealed artifact")
    except integrity.IntegrityError as exc:
        raise FinalRunError(f"the artifact does not verify; nothing was written: {exc}") from exc
    return sealed, integrity.write_new(destination(target, method, snapshot["head"], canonical, root), data,
                                       ".phase2-final-")


# ---------------------------------------------------------------- real backend


class RealBackend(Backend):
    """The GPU backend: production wiring, the pilot corpus package and the pinned models."""

    def __init__(self, root: Path = ROOT):
        self.root = root

    def load_inputs(self) -> dict:
        return m44.load_inputs()

    def check_code_constants(self) -> dict:
        return m44.check_code_constants()

    def reranker_constants(self) -> dict:
        from dask.infrastructure.reranking import transformers_bge as adapter

        return {"model": adapter.MODEL_ID, "revision": adapter.MODEL_REVISION, "dtype": adapter.DTYPE,
                "device": adapter.DEVICE, "max_pair_tokens": adapter.MAX_LENGTH,
                "implementation": f"{adapter.__name__}:{adapter.TransformersBgeReranker.__name__}"}

    def git_blob(self, path: str) -> str:
        return "git-blob:" + git(self.root, "hash-object", "--", path).strip()

    def reference_profile(self) -> dict:
        return m44.reference_profile()

    def observe_hardware(self) -> dict:
        return m44.observe_hardware()

    def hardware_mismatches(self, device, observed, profile) -> list:
        return m44.hardware_mismatches(device, observed, profile)

    def gpu_snapshot(self):
        from scripts import retrieval_latency as latency

        return latency.gpu_processes_snapshot()

    def clock(self, device):
        from scripts import retrieval_latency as latency

        return latency.Clock(device)

    def settings(self, method: str, device: str, cache_dir: str | None):
        from dask.composition_root.config import Settings

        return Settings(
            app_name="d-ask-phase2-final-benchmark", environment="benchmark", log_level="WARNING",
            retrieval_mode=method, retrieval_candidate_depth=integrity.FROZEN_HYBRID["candidate_depth"],
            embedding_candidate_id=m44.CANDIDATE_ID, embedding_device=device, embedding_cache_dir=cache_dir,
            embedding_local_files_only=True, reranker_cache_dir=cache_dir, reranker_local_files_only=True,
            hwp_python_path=str(self.root / m44.P0_VENV_PYTHON))

    def build_runtime(self, method, device, cache_dir, inputs, clock) -> Runtime:
        from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
        from dask.composition_root.wiring import (
            build_document_registry,
            build_embedding,
            build_reranker,
            build_stack,
        )
        from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES

        config = asdict(FROZEN_CANDIDATES[m44.CANDIDATE_ID])
        m44.check_candidate(config, inputs["reference"]["candidate"])
        settings = self.settings(method, device, cache_dir)
        order, cold = [], {}
        recorder = None
        if method == HYBRID_RERANK:
            # The production factory, before the embedding as the production wiring does.
            ns, inner = clock.time(lambda: build_reranker(settings))
            cold["reranker_load"] = ns
            order.append("reranker_load")
            self.check_loaded_reranker(inner)
            recorder = RecordingReranker(inner)
        ns, adapter = clock.time(lambda: build_embedding(settings))
        cold["model_load"] = ns
        order.append("model_load")
        stack = build_stack(settings, embedding=adapter, reranker=recorder)
        components = inspect_components(stack, method, recorder)

        def load():
            documents = load_corpus_package(self.root / m44.CORPUS_MANIFEST)
            return bootstrap_index(parser=stack.parser, embedding=stack.embedding, search_index=stack.search_index,
                                   documents=documents, registry=build_document_registry(stack.search_index),
                                   sparse_index=stack.sparse_index)

        ns, indexed = clock.time(load)
        cold["corpus_load_and_indexing"] = ns
        order.append("corpus_load_and_indexing")
        return Runtime(stack=stack, components=components, candidate_config=asdict(stack.candidate), cold=cold,
                       order=order, indexed_document_ids=[d.document_id for d in indexed],
                       chunk_check=m44.check_chunks(stack, inputs["c0_chunks"]), recorder=recorder,
                       controls=m44.controls_record(inputs))

    @staticmethod
    def check_loaded_reranker(inner) -> None:
        """Observed (not declared) load conditions: every parameter fp16 on the CUDA device."""
        model = getattr(inner, "_model", None)
        require(model is not None, "the production reranker exposes no model to verify")
        dtypes = {str(p.dtype) for p in model.parameters()}
        devices = {p.device.type for p in model.parameters()}
        require(dtypes == {"torch.float16"} and devices == {"cuda"},
                f"the loaded reranker is {sorted(dtypes)} on {sorted(devices)}, not float16 on cuda")

    def resources(self, device) -> tuple:
        from scripts import retrieval_latency as latency

        peak_rss = latency._proc_status_bytes("VmHWM")
        if device != "cuda":
            return peak_rss, None, None
        import torch

        return (peak_rss, int(torch.cuda.max_memory_allocated()),
                m44.other_gpu_processes(latency.gpu_processes_snapshot(), os.getpid()))

    def environment(self, device, gpu_at_start) -> dict:
        from scripts import retrieval_latency as latency

        return latency.environment(device, gpu_at_start)


# --------------------------------------------------------------------------- CLI


def main(argv=None, backend: Backend | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--method", choices=METHODS, required=True)
    parser.add_argument("--device", choices=("cpu", "cuda"), required=True)
    parser.add_argument("--cache-dir", help="Hugging Face cache for the embedding and reranker snapshots")
    parser.add_argument("--after", metavar="PREDECESSOR_RESULT",
                        help="HYBRID: the DENSE result; HYBRID_RERANK: the HYBRID result "
                             "(required when canonical)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--canonical", action="store_true",
                      help="FROZEN protocol, clean revision, reference CUDA profile; writes "
                           "evaluation/results/p2-final-*.json")
    mode.add_argument("--diagnostic-output", metavar="PATH",
                      help="non-canonical run (run_class DIAGNOSTIC, no manifest); PATH must be outside "
                           "evaluation/results/")
    args = parser.parse_args(argv)
    try:
        canonical = args.canonical
        revision = git(ROOT, "rev-parse", "HEAD").strip()
        target = expected_result(ROOT, args.method, revision) if canonical else Path(args.diagnostic_output)
        started = time.monotonic()
        artifact, digest = execute(args.method, backend or RealBackend(), device=args.device, canonical=canonical,
                                   target=target, after=args.after, cache_dir=args.cache_dir)
        warm = artifact["latency"]["warm"]["retrieval"]
        at_k = artifact["computation"]["metrics"]["at_k"]
        print(f"{artifact['run_class']} {args.method}: {target} sha256={digest}")
        print("  sufficiency " + " ".join(f"@{k}={at_k[k]['sufficiency']:.4f}" for k in at_k)
              + f" mrr={artifact['computation']['metrics']['mrr']:.4f}")
        print("  retrieval p95 " + " ".join(f"@{k}={v['p95_ms']:.3f}ms" for k, v in warm.items())
              + f" ({time.monotonic() - started:.0f}s)")
        return 0
    except (FinalRunError, integrity.IntegrityError, m44.Phase2Error, FileExistsError, OSError, ValueError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
