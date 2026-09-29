"""Phase 2 method-comparison runner — Dense vs Hybrid (M4-4).

Protocol: docs/evaluation/phase2-hybrid-benchmark-protocol.md (the owner of
every rule this module executes). One process runs one method:

    DENSE   Phase 1 control    build_stack(retrieval_mode=DENSE)
    HYBRID  Dense + BM25 + RRF build_stack(retrieval_mode=HYBRID)

Nothing here retrieves, fuses or scores on its own. Both methods run the
production objects the composition root assembles (`RetrievalService`,
`InMemoryExactSearchIndex`, `InMemoryBm25Index`, `PublicationHybridReader`,
`ReciprocalRankFusionPolicy`), loaded through the production corpus bootstrap,
and the runner checks the assembled types before it measures anything. Quality
metrics come from the one Phase 1 implementation (`scripts.stage2_metrics`),
whose bytes must equal the hash the Phase 1 reference artifact recorded.

The runner stops (fail closed) when any frozen input, code constant, chunk,
component or the Phase 1 dense ranking differs from the protocol. It never
substitutes a value to keep going.

Canonical runs (protocol §11.1) additionally require, fail closed:

  - a clean source snapshot at start that is unchanged when the run ends; the
    artifact is written only after that re-check (P1-01)
  - the ADR-001 §4.5 reference hardware and no other GPU compute process at
    start or after measurement (P1-02)
  - HYBRID chained to the canonical DENSE result of the same snapshot (A → B)
  - the Kanana candidate config equal to the Phase 1 accepted record (P1-03)

Artifacts are sealed through `scripts.phase2_integrity` (P1-04). Anything else
is a diagnostic run, which may only be written outside evaluation/results/.

Run (application runtime, not .venv-stage1):
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_runner \\
        --method DENSE --device cuda --canonical
    ... --method HYBRID --device cuda --canonical --after evaluation/results/p2-dense-kanana-c0-<rev8>.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from scripts import golden_tools
from scripts import phase2_integrity as integrity
from scripts import stage2_metrics as metrics

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "evaluation/results"

PROTOCOL = "docs/evaluation/phase2-hybrid-benchmark-protocol.md"
PROTOCOL_VERSION = "v1"
PHASE1_PLAN = "docs/evaluation/retrieval-benchmark-plan.md"
PHASE1_PLAN_SHA256 = "96936a902ddef93b20efc34fc9f1d206a9c5338e02887bd650a58b4704399d63"
GOLDEN = "evaluation/datasets/golden-v1.jsonl"
GOLDEN_VERSION = "golden-v1"
GOLDEN_SHA256 = "99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32"
CORPUS_MANIFEST = "evaluation/corpus/pilot-v0.1/manifest.jsonl"
CORPUS_VERSION = "pilot-v0.1"
CORPUS_SHA256 = "43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4"
C0_PAYLOAD = "evaluation/chunked/pilot-v0.1/c0/chunks/common.json"
C0_PAYLOAD_SHA256 = "52ff06618d26f903d56d95a713a6f045d53986c568c47445a4a68afce21a53be"
P0_PARSE_REPORT = "evaluation/parsed/pilot-v0.1/parse-report.json"
PHASE1_REFERENCE = "evaluation/results/stage3-kanana-2-1b-c0-b3e914b1.json"
PHASE1_REFERENCE_SHA256 = "86d17eb9a8d0bc9f040def44691dc8a288c88a33b50e39463d0cd6940e7338f8"
METRICS_PATH = "scripts/stage2_metrics.py"
METRICS_IMPLEMENTATION = "scripts.stage2_metrics:evaluate"
DEPENDENCY_LOCK = "uv.lock"
P0_VENV_PYTHON = ".venv-p0/bin/python"
# ADR-001 §4.5 reference profile, measured: the canonical Kanana CUDA latency
# artifact ADR-001 lists (§4.4 table). Source of truth for the hardware guard.
REFERENCE_LATENCY = "evaluation/results/retrieval-latency-kanana-2-1b-cuda-009b592b.json"
REFERENCE_LATENCY_SHA256 = "716f1a62f69fafedff5ad0b4a40d93f9cc8c5929f16757e7d4363707bbda148d"

SERIES_ID = "phase2-hybrid-series-001"
STAGE = integrity.STAGE
KIND = integrity.RUN_KIND
CANDIDATE_ID = "kanana-nano-2-1b-embedding"
CANDIDATE_SHORT = integrity.CANDIDATE_SHORT
METHODS = integrity.METHODS  # also the protocol §7.2 execution order: A, then B
K_VALUES = (1, 3, 5)         # evaluation K (Plan §3.1)
K_MAX = 7                    # full document ranking / MRR bound = pilot document count

# Protocol §5. Compared with the code constants before anything is loaded.
FROZEN_HYBRID = {
    "scoring_id": "bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1",
    "tokenizer_id": "nfkc-casefold-word-hangul-bigram-v1",
    "k1": 1.2,
    "b": 0.75,
    "fusion_id": "rrf-k=60",
    "rrf_k": 60,
    "candidate_depth": 20,
}

# Protocol §7.2: the retrieval-latency-v0.2 warm protocol, unchanged.
WARMUP_PASSES = 3
MEASURED_PASSES = 20

GPU_POLICY = ("no other GPU compute process at start or after measurement "
              "(ADR-001 §4.5 standalone profile; protocol §11.1)")


class Phase2Error(RuntimeError):
    """A frozen input, constant or invariant differs from the protocol."""


def require(condition, message):
    if not condition:
        raise Phase2Error(message)


# ---------------------------------------------------------------- identity


sha256_bytes = integrity.sha256_bytes
canonical_bytes = integrity.canonical_bytes


def sha256_file(path: str) -> str:
    return sha256_bytes((ROOT / path).read_bytes())


def reference(path: str) -> dict:
    return {"path": path, "sha256": sha256_file(path)}


def pinned(path: str, expected: str, label: str) -> dict:
    ref = reference(path)
    require(ref["sha256"] == expected, f"{label} {path} differs from the protocol hash")
    return ref


def _git(args, text=True):
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=text)
    if result.returncode != 0:
        error = result.stderr if text else result.stderr.decode("utf-8", "replace")
        raise Phase2Error(f"git {' '.join(args)} failed: {error.strip()}")
    return result.stdout


def git(*args: str) -> str:
    return _git(args)


def git_blob(path: str) -> str:
    """Immutable identity of a source file's bytes (Run Manifest §4.3 version)."""
    return "git-blob:" + git("hash-object", "--", path).strip()


# ------------------------------------------------------ source snapshot (P1-01)

SNAPSHOT_FINGERPRINT = ("head", "tracked", "staged", "untracked")


def _entries(output: str) -> list[str]:
    return sorted(entry for entry in output.split("\0") if entry)


def _file_identity(path: str) -> str:
    target = ROOT / path
    if target.is_symlink():
        return "symlink:" + os.readlink(target)
    return sha256_bytes(target.read_bytes())


def source_snapshot() -> dict:
    """HEAD, tracked (worktree vs index), staged and untracked state of the repository.

    Only untracked files matching `integrity.ALLOWED_OUTPUT_PATTERNS` are left
    out of the fingerprint; tracked and staged changes are never excluded.
    """
    diff = ("--no-ext-diff", "--no-textconv", "--binary")
    untracked, allowed = [], []
    for path in _entries(git("ls-files", "--others", "--exclude-standard", "-z")):
        (allowed if integrity.is_allowed_output(path) else untracked).append(path)
    return {
        "head": git("rev-parse", "HEAD").strip(),
        "tracked": {"paths": _entries(git("diff", "--name-only", "-z")),
                    "diff_sha256": sha256_bytes(_git(("diff", *diff), text=False))},
        "staged": {"paths": _entries(git("diff", "--cached", "--name-only", "-z")),
                   "diff_sha256": sha256_bytes(_git(("diff", "--cached", *diff), text=False))},
        "untracked": [[path, _file_identity(path)] for path in untracked],
        "allowed_outputs_present": allowed,
    }


def fingerprint(snapshot: dict) -> dict:
    return {key: snapshot[key] for key in SNAPSHOT_FINGERPRINT}


def snapshot_is_clean(snapshot: dict) -> bool:
    return not (snapshot["tracked"]["paths"] or snapshot["staged"]["paths"] or snapshot["untracked"])


def verify_snapshot_unchanged(start: dict) -> dict:
    """P1-01: the tree at publication must be the tree the run started from."""
    now = source_snapshot()
    changed = [key for key in SNAPSHOT_FINGERPRINT if start[key] != now[key]]
    require(not changed, f"source tree changed during the run ({', '.join(changed)}); "
                         "refusing to publish (protocol §11.1)")
    return now


def provenance(snapshot: dict, canonical: bool) -> dict:
    """Protocol §11.1: a canonical run needs a clean tree; nothing is relaxed."""
    dirty = not snapshot_is_clean(snapshot)
    if canonical:
        require(not dirty, "canonical run refused: the working tree has uncommitted source "
                           "changes (protocol §11.1). Commit them or run a diagnostic.")
    return {
        "source_revision": snapshot["head"],
        "working_tree_dirty": dirty,
        # Identifies the exact tree, dirty or clean; equal for A and B of one pair.
        "source_snapshot": fingerprint(snapshot),
        "allowed_output_patterns": list(integrity.ALLOWED_OUTPUT_PATTERNS),
        "observed_at": datetime.now(timezone.utc).isoformat(),
    }


# -------------------------------------------------- reference environment (P1-02)


RAM_CLASS_STEP_GIB = 8


def ram_class_gib(memory_bytes: int) -> int:
    """ADR-001 §4.5 "128 GiB class" from MemTotal.

    MemTotal is installed memory minus kernel/firmware reservations, so it is
    rounded *up* to the 8 GiB step: 125.5 GiB (the reference host) -> 128, while
    a 96 GiB host stays 96 and fails. A 128 GiB host reserving more than 8 GiB
    also fails: fail closed, never silently accepted.
    """
    return math.ceil(memory_bytes / 2 ** 30 / RAM_CLASS_STEP_GIB) * RAM_CLASS_STEP_GIB


def reference_profile() -> dict:
    """The §4.5 profile as measured in the Phase 1 reference artifact; nothing typed in."""
    source = pinned(REFERENCE_LATENCY, REFERENCE_LATENCY_SHA256, "Phase 1 reference latency artifact")
    env = json.loads((ROOT / REFERENCE_LATENCY).read_text(encoding="utf-8"))["environment"]
    gpus = [[field.strip() for field in line.split(",")] for line in env["accelerator_detail"].splitlines()]
    return {"source": source, "device": env["device"], "accelerator": env["accelerator"],
            "gpus": [[g[0], g[2]] for g in gpus],
            "host_ram_class_gib": ram_class_gib(env["memory_total_bytes"])}


def observe_hardware() -> dict:
    """Before any CUDA call: nvidia-smi in a child process and the host MemTotal."""
    from scripts import retrieval_latency as latency

    out = latency._nvidia_smi("--query-gpu=name,memory.total", "--format=csv,noheader")
    gpus = None if out is None else [[f.strip() for f in line.split(",")] for line in out.splitlines()]
    return {"gpus": gpus,
            "host_memory_total_bytes": os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")}


def hardware_mismatches(device: str, observed: dict, profile: dict) -> list[str]:
    """Exact: device, GPU list (name, total memory). Class: host RAM."""
    problems = []
    if device != profile["device"]:
        problems.append(f"device {device} is not {profile['device']}")
    if observed["gpus"] is None:
        problems.append("nvidia-smi unavailable: the GPU cannot be verified")
    elif observed["gpus"] != profile["gpus"]:
        problems.append(f"GPUs {observed['gpus']} are not the reference {profile['gpus']}")
    ram = ram_class_gib(observed["host_memory_total_bytes"])
    if ram != profile["host_ram_class_gib"]:
        problems.append(f"host RAM class {ram} GiB is not {profile['host_ram_class_gib']} GiB")
    return problems


def other_gpu_processes(snapshot: str | None, own_pid: int) -> list[str] | None:
    """nvidia-smi compute apps other than this process; None if it could not be read."""
    if snapshot is None:
        return None
    return [line for line in snapshot.splitlines()
            if line.strip() and line.split(",")[0].strip() != str(own_pid)]


# ------------------------------------------------------ candidate guard (P1-03)


def _compact(value) -> bytes:
    """Run Manifest §10.1 candidate config serialization."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def check_candidate(config: dict, reference_candidate: dict) -> dict:
    """The full candidate config must equal the Phase 1 accepted record, byte for byte."""
    expected = reference_candidate["config"]
    require(sha256_bytes(_compact(expected)) == reference_candidate["config_sha256"]
            and expected.get("model") == reference_candidate["model"]
            and expected.get("revision") == reference_candidate["revision"],
            "the Phase 1 reference candidate record is not self-consistent")
    missing = object()
    differing = sorted(k for k in set(config) | set(expected)
                       if config.get(k, missing) != expected.get(k, missing))
    # JSON bytes also separate values Python equates (True == 1).
    require(not differing and _compact(config) == _compact(expected),
            f"embedding candidate differs from the Phase 1 accepted config: {differing or 'value types'}")
    return {"reference": PHASE1_REFERENCE, "config_sha256": reference_candidate["config_sha256"],
            "fields": sorted(expected), "exact_match": True}


# ---------------------------------------------------- execution order (A -> B)


def execution_record(method: str, after, canonical: bool, snapshot: dict) -> dict:
    """Protocol §7.2: B names the A result it follows, by bytes, not by timestamps."""
    record = {"series_id": SERIES_ID, "method_order": list(METHODS),
              "position": METHODS.index(method) + 1, "predecessor": None}
    if method == METHODS[0]:
        require(after is None, "DENSE runs first; it takes no --after")
        return record
    if after is None:
        require(not canonical, "a canonical HYBRID run requires --after <canonical DENSE result> "
                               "(protocol §7.2: A, then B)")
        return record
    path = Path(after)
    data = path.read_bytes()
    try:
        predecessor = integrity.verify_run(data, "predecessor")
    except integrity.IntegrityError as exc:
        raise Phase2Error(str(exc)) from exc
    require(predecessor["method"] == METHODS[0], "the predecessor is not a DENSE run")
    require(predecessor["run_class"] == ("CANONICAL" if canonical else "DIAGNOSTIC"),
            "the predecessor's run class differs from this run's")
    require(predecessor["provenance"]["source_snapshot"] == fingerprint(snapshot),
            "the predecessor ran on a different source snapshot")
    if canonical:
        expected = RESULTS / f"p2-{METHODS[0].lower()}-{CANDIDATE_SHORT}-{snapshot['head'][:8]}.json"
        require(path.resolve() == expected.resolve(), f"the canonical predecessor must be {expected}")
        require((predecessor.get("environment_guard") or {}).get("passed") is True,
                "the predecessor did not pass the environment guard")
    record["predecessor"] = integrity.run_identity(integrity.path_label(path, ROOT), data, predecessor)
    return record


# ------------------------------------------------------------------ inputs


def check_code_constants() -> dict:
    """Protocol §5: the code must hold the frozen hybrid values, or nothing runs."""
    from dask.ai.retrieval import rrf
    from dask.composition_root import config
    from dask.infrastructure.search import bm25, tokenizer

    actual = {
        "scoring_id": bm25.SCORING_ID,
        "tokenizer_id": tokenizer.TOKENIZER_ID,
        "k1": bm25.BM25_K1,
        "b": bm25.BM25_B,
        "fusion_id": rrf.FUSION_ID,
        "rrf_k": rrf.RRF_K,
        "candidate_depth": config.DEFAULT_RETRIEVAL_CANDIDATE_DEPTH,
    }
    differing = sorted(k for k in FROZEN_HYBRID if actual[k] != FROZEN_HYBRID[k])
    require(not differing, f"code constants differ from protocol §5: {differing}")
    require(FROZEN_HYBRID["candidate_depth"] >= K_MAX, "candidate_depth must be >= K_max")
    return actual


def partition(items, eligible_documents):
    """Benchmark Plan §4.3 Evaluable(item, run); records in Run Manifest §8.2 form."""
    evaluable, excluded = [], []
    for item in sorted(items, key=lambda i: i["id"]):
        groups = item["evidence_groups"]
        if not groups:
            excluded.append({"item_id": item["id"], "reason_code": "UNANSWERABLE",
                             "blocking_document_ids": [], "detail": None})
            continue
        documents = [{e["document_id"] for e in g["items"]} for g in groups]
        if any(d <= eligible_documents for d in documents):
            evaluable.append(item)
        else:
            excluded.append({"item_id": item["id"], "reason_code": "NO_ELIGIBLE_EVIDENCE_GROUP",
                             "blocking_document_ids": sorted(set().union(*documents) - eligible_documents),
                             "detail": None})
    return evaluable, excluded


def load_inputs() -> dict:
    """Every frozen input of protocol §2/§4, verified before any model is loaded."""
    identities = {
        "protocol": reference(PROTOCOL),
        "phase1_plan": pinned(PHASE1_PLAN, PHASE1_PLAN_SHA256, "Phase 1 Benchmark Plan"),
        "golden": {**pinned(GOLDEN, GOLDEN_SHA256, "Golden Dataset"), "version": GOLDEN_VERSION},
        "corpus": {**pinned(CORPUS_MANIFEST, CORPUS_SHA256, "corpus manifest"), "version": CORPUS_VERSION},
        "c0_payload": pinned(C0_PAYLOAD, C0_PAYLOAD_SHA256, "frozen C0 payload"),
        "phase1_reference": pinned(PHASE1_REFERENCE, PHASE1_REFERENCE_SHA256,
                                   "Phase 1 reference artifact"),
        "p0_parse_report": reference(P0_PARSE_REPORT),
    }
    reference_run = json.loads((ROOT / PHASE1_REFERENCE).read_text(encoding="utf-8"))
    recorded = reference_run["computation"]["metric_implementation"]
    require(recorded["path"] == METRICS_PATH and recorded["implementation"] == METRICS_IMPLEMENTATION
            and recorded["sha256"] == sha256_file(METRICS_PATH),
            "scripts/stage2_metrics.py differs from the metric implementation Phase 1 recorded")
    identities["metric_implementation"] = {"implementation": METRICS_IMPLEMENTATION,
                                           **reference(METRICS_PATH)}

    report = json.loads((ROOT / P0_PARSE_REPORT).read_text(encoding="utf-8"))
    texts = {}
    for document in report["documents"]:
        entry = document["text"]
        data = (ROOT / entry["path"]).read_bytes()
        require(sha256_bytes(data) == entry["sha256"],
                f"frozen P0 text of {document['document_id']} differs from its parse report")
        texts[document["document_id"]] = data.decode("utf-8")

    corpus = [json.loads(line) for line in (ROOT / CORPUS_MANIFEST).read_text(encoding="utf-8").splitlines()
              if line.strip()]
    chunks = json.loads((ROOT / C0_PAYLOAD).read_text(encoding="utf-8"))
    return {
        "identities": identities,
        "items": golden_tools.load_items(ROOT / GOLDEN),
        "corpus_document_ids": sorted(r["document_id"] for r in corpus),
        "p0_texts": texts,
        "p0_control": report["control"],
        "c0_chunks": sorted((c["chunk_id"], c["document_id"], c["raw_text"]) for c in chunks),
        "reference": reference_run["computation"],
    }


# -------------------------------------------------------------------- stack


def settings_for(method: str, device: str, cache_dir: str | None):
    from dask.composition_root.config import Settings

    return Settings(
        app_name="d-ask-phase2-benchmark",
        environment="benchmark",
        log_level="WARNING",
        retrieval_mode=method,
        retrieval_candidate_depth=FROZEN_HYBRID["candidate_depth"],
        embedding_candidate_id=CANDIDATE_ID,
        embedding_device=device,
        embedding_cache_dir=cache_dir,
        embedding_local_files_only=True,
        hwp_python_path=str(ROOT / P0_VENV_PYTHON),
    )


def _qualname(value) -> str:
    kind = type(value)
    return f"{kind.__module__}:{kind.__qualname__}"


def inspect_components(stack, method: str) -> dict:
    """Protocol §3: the assembled objects are the production classes and values."""
    from dask.ai.retrieval.rrf import ReciprocalRankFusionPolicy
    from dask.ai.retrieval.service import RetrievalService
    from dask.infrastructure.search.bm25 import InMemoryBm25Index
    from dask.infrastructure.search.hybrid_read import PublicationHybridReader
    from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

    retrieval = stack.retrieval
    require(type(retrieval) is RetrievalService, "retrieval is not the production RetrievalService")
    require(retrieval.mode.value == method, f"assembled mode {retrieval.mode.value} is not {method}")
    require(type(stack.search_index) is InMemoryExactSearchIndex,
            "the dense index is not the production S0-compatible index")
    # The service's injected components. Read, never replaced.
    hybrid = retrieval._hybrid
    record = {
        "retrieval_service": _qualname(retrieval),
        "mode": retrieval.mode.value,
        "dense_index": _qualname(stack.search_index),
        "embedding": _qualname(stack.embedding),
        "parser": _qualname(stack.parser),
        "embedding_candidate": stack.candidate.candidate_id,
    }
    if method == "DENSE":
        require(hybrid is None and stack.sparse_index is None,
                "a DENSE stack must hold no sparse index, reader or fusion")
        record.update(sparse_index=None, hybrid_reader=None, fusion=None, fusion_id=None,
                      candidate_depth=None, reranker=None)
        return record
    require(hybrid is not None, "a HYBRID stack has no hybrid components")
    require(type(hybrid.legs) is PublicationHybridReader, "legs are not the production reader")
    require(type(hybrid.fusion) is ReciprocalRankFusionPolicy, "fusion is not the production RRF")
    require(type(stack.sparse_index) is InMemoryBm25Index, "sparse index is not the production BM25")
    require(hybrid.reranker is None, "M4-4 compares HYBRID without a reranker")
    require(hybrid.fusion.fusion_id == FROZEN_HYBRID["fusion_id"]
            and hybrid.fusion.k == FROZEN_HYBRID["rrf_k"], "fusion constant differs from protocol §5")
    require(hybrid.candidate_depth == FROZEN_HYBRID["candidate_depth"],
            "candidate_depth differs from protocol §5")
    require(stack.sparse_index.publication is stack.search_index.publication,
            "dense and sparse indexes do not share one publication cell")
    require(hybrid.legs._dense is stack.search_index and hybrid.legs._sparse is stack.sparse_index,
            "the hybrid reader does not read the stack's own indexes")
    record.update(sparse_index=_qualname(stack.sparse_index), hybrid_reader=_qualname(hybrid.legs),
                  fusion=_qualname(hybrid.fusion), fusion_id=hybrid.fusion.fusion_id,
                  candidate_depth=hybrid.candidate_depth, reranker=None)
    return record


def check_chunks(stack, frozen_chunks) -> dict:
    """Protocol §4: indexed chunks are exactly the frozen C0 payload."""
    from dask.infrastructure.search.in_memory_exact import published_chunks

    rows = published_chunks(stack.search_index.publication.current)
    require(rows is not None, "the dense index holds no generation")
    indexed = sorted((row[0], row[1], row[2]) for row in rows)
    require(indexed == list(frozen_chunks),
            f"indexed chunks ({len(indexed)}) differ from the frozen C0 payload ({len(frozen_chunks)})")
    if stack.sparse_index is not None:
        require(len(stack.sparse_index) == len(indexed), "the BM25 index holds different chunks")
    return {"chunk_count": len(indexed), "document_count": len({row[1] for row in indexed}),
            "matches_frozen_c0_payload": True}


# --------------------------------------------------------------- analysis


def check_phase1_fidelity(label: str, rankings: dict, reference: dict) -> dict:
    """Protocol §4: the dense ranking must equal the Phase 1 reference, item by item."""
    expected = {item: [row["document_id"] for row in rows] for item, rows in reference["rankings"].items()}
    differing = sorted(item for item, ranking in rankings.items() if ranking != expected.get(item))
    require(not differing, f"{label} ranking differs from the Phase 1 reference for {differing}: "
                           "the Phase 1 dense control moved (protocol §4)")
    return {"reference": PHASE1_REFERENCE, "items_compared": len(rankings), "all_match": True}


def k_boundary_ties(rankings_with_scores: dict, k_values) -> list[dict]:
    """Plan §3.1.1 observation: exact score ties at each K cutoff."""
    rows = []
    for item_id, ranking in sorted(rankings_with_scores.items()):
        for k in k_values:
            if k >= len(ranking):
                rows.append({"item_id": item_id, "k": k, "boundary_applicable": False,
                             "boundary_score": None, "tied_document_ids": [],
                             "crosses_k_boundary": False})
                continue
            boundary = ranking[k - 1]["score"]
            rows.append({"item_id": item_id, "k": k, "boundary_applicable": True,
                         "boundary_score": boundary,
                         "tied_document_ids": [r["document_id"] for r in ranking if r["score"] == boundary],
                         "crosses_k_boundary": ranking[k]["score"] == boundary})
    return rows


def serialize_metrics(scores) -> dict:
    """JSON projection of `stage2_metrics.evaluate`; no value is recomputed."""
    def quote(value):
        return {"hits": value["hits"], "denominator": value["denominator"], "rate": value["rate"],
                "not_applicable": value["not_applicable"],
                "not_applicable_item_ids": list(value["not_applicable_item_ids"])}

    at_k = {}
    for k, value in scores["at_k"].items():
        at_k[str(k)] = {
            "sufficiency": value["sufficiency"],
            "document_recall_macro": value["document_recall_macro"],
            "document_recall_micro": value["document_recall_micro"],
            "quote_hit": {**quote(value["quote_hit"]), "by_evidence_form": {
                form: quote(segment) for form, segment in value["quote_hit"]["by_evidence_form"].items()}},
            "per_item": {item_id: {"sufficiency": row.sufficiency, "recall_hits": row.recall_hits,
                                   "relevant_total": row.relevant_total,
                                   "reciprocal_rank": row.reciprocal_rank, "quote_hit": row.quote_hit}
                         for item_id, row in value["items"].items()},
        }
    return {"evaluable_item_ids": list(scores["evaluable_item_ids"]),
            "evaluable_item_count": scores["evaluable_item_count"],
            "k_values": list(scores["k_values"]), "mrr": scores["mrr"], "at_k": at_k}


def _rows(candidates) -> list[dict]:
    return [{"document_id": c.document_id, "chunk_id": c.chunk_id, "score": c.score} for c in candidates]


def _evidence_rows(result) -> list[dict]:
    return [{"document_id": e.document_id, "chunk_id": e.chunk_id, "score": e.retrieval_score}
            for e in result.evidence]


# --------------------------------------------------------------------- run


def run(method: str, device: str, *, canonical: bool, snapshot: dict, after=None,
        cache_dir: str | None = None) -> dict:
    from scripts import retrieval_latency as latency

    require(method in METHODS, f"method must be one of {METHODS}")
    prov = provenance(snapshot, canonical)
    execution = execution_record(method, after, canonical, snapshot)
    inputs = load_inputs()
    constants = check_code_constants()

    from dask.infrastructure.embedding.frozen_candidate import FROZEN_CANDIDATES

    frozen_config = asdict(FROZEN_CANDIDATES[CANDIDATE_ID])
    candidate_guard = check_candidate(frozen_config, inputs["reference"]["candidate"])

    # P1-02, before any CUDA call in this process.
    profile = reference_profile()
    observed = observe_hardware()
    mismatches = hardware_mismatches(device, observed, profile)
    gpu_at_start = latency.gpu_processes_snapshot() if device == "cuda" else None
    others_at_start = other_gpu_processes(gpu_at_start, os.getpid()) if device == "cuda" else None
    if canonical:
        require(not mismatches, f"not the reference environment: {mismatches}")
        require(others_at_start == [], f"GPU policy: {GPU_POLICY}; found {others_at_start}")

    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
    from dask.ai.retrieval.fusion import RankedCandidates
    from dask.ai.retrieval.service import DENSE_RETRIEVER, SPARSE_RETRIEVER
    from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
    from dask.composition_root.wiring import build_document_registry, build_embedding, build_stack

    settings = settings_for(method, device, cache_dir)
    clock = latency.Clock(device)
    order, cold = [], {}

    load_ns, adapter = clock.time(lambda: build_embedding(settings))
    cold["model_load"] = load_ns
    order.append("model_load")
    stack = build_stack(settings, embedding=adapter)
    components = inspect_components(stack, method)
    check_candidate(asdict(stack.candidate), inputs["reference"]["candidate"])

    def load():
        documents = load_corpus_package(ROOT / CORPUS_MANIFEST)
        return bootstrap_index(parser=stack.parser, embedding=stack.embedding,
                               search_index=stack.search_index, documents=documents,
                               registry=build_document_registry(stack.search_index),
                               sparse_index=stack.sparse_index)

    index_ns, indexed = clock.time(load)
    cold["corpus_load_and_indexing"] = index_ns
    order.append("corpus_load_and_indexing")
    chunk_check = check_chunks(stack, inputs["c0_chunks"])

    # bootstrap_index is all-or-nothing: every document it returns is benchmark-eligible.
    indexed_ids = sorted({d.document_id for d in indexed})
    require(indexed_ids == inputs["corpus_document_ids"], "indexed documents differ from the corpus")
    eligibility = [{"document_id": d, "eligible": True, "reason_code": None, "detail": None}
                   for d in indexed_ids]
    items, excluded = partition(inputs["items"], set(indexed_ids))
    ref_eval = inputs["reference"]["evaluation"]
    require([i["id"] for i in items] == ref_eval["evaluable_item_ids"]
            and excluded == ref_eval["excluded_items"],
            "the evaluable partition differs from the Phase 1 reference")
    queries = [(item["id"], item["query"]) for item in items]
    no_context = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
    retrieval = stack.retrieval
    hybrid = retrieval._hybrid

    first_ns, _ = clock.time(lambda: retrieval.retrieve(QueryContext(queries[0][1], no_context),
                                                        top_k=max(K_VALUES)))
    cold["first_retrieval_after_ready"] = first_ns
    order.append("first_retrieval_after_ready")

    # Quality pass: one K_max retrieval per item gives the document ranking.
    ranked, legs = {}, {}
    for item_id, text in queries:
        result = retrieval.retrieve(QueryContext(text, no_context), top_k=K_MAX)
        require(result.trace.strategy == method, f"{item_id}: trace strategy {result.trace.strategy}")
        ranked[item_id] = _evidence_rows(result)
        require(len(ranked[item_id]) == K_MAX, f"{item_id}: ranking holds {len(ranked[item_id])} "
                                               f"documents, not K_max={K_MAX}")
        if hybrid is not None:
            read = hybrid.legs.read(stack.embedding.embed_query(text), text, top_k=hybrid.candidate_depth)
            legs[item_id] = {"dense": _rows(read.dense), "sparse": _rows(read.sparse)}
            fused = {row["document_id"] for row in ranked[item_id]}
            require(fused <= {r["document_id"] for leg in legs[item_id].values() for r in leg},
                    f"{item_id}: a fused document came from no leg")
    order.append("quality_pass")
    rankings = {item: [row["document_id"] for row in rows] for item, rows in ranked.items()}
    if method == "DENSE":
        fidelity = {"final_ranking": check_phase1_fidelity(method, rankings, inputs["reference"])}
    else:
        fidelity = {"dense_leg": check_phase1_fidelity(
            "HYBRID dense leg", {i: [r["document_id"] for r in leg["dense"]] for i, leg in legs.items()},
            inputs["reference"])}

    scores = metrics.evaluate(items, rankings, parsed_texts=inputs["p0_texts"], k_values=K_VALUES)

    # Latency passes (protocol §7.2).
    samples = []
    prefix_mismatches = set()

    def one_pass(pass_index, record):
        for item_id, text in queries:
            a_ns, vector = clock.time(lambda: stack.embedding.embed_query(text))
            parts = []
            if hybrid is None:
                for k in K_VALUES:
                    ns, _ = clock.time(lambda k=k: stack.search_index.search(vector, top_k=k), sync=False)
                    parts.append(("dense_search", k, ns))
            else:
                depth = hybrid.candidate_depth
                ns, read = clock.time(lambda: hybrid.legs.read(vector, text, top_k=depth), sync=False)
                parts.append(("legs_read", None, ns))
                generations = stack.search_index.publication.current
                ns, _ = clock.time(lambda: stack.sparse_index.search_generation(
                    generations, text, top_k=depth), sync=False)
                parts.append(("sparse_leg", None, ns))
                pair = (RankedCandidates(DENSE_RETRIEVER, tuple(read.dense)),
                        RankedCandidates(SPARSE_RETRIEVER, tuple(read.sparse)))
                ns, _ = clock.time(lambda: hybrid.fusion.fuse(pair, limit=depth), sync=False)
                parts.append(("fusion", None, ns))
            for k in K_VALUES:
                ns, result = clock.time(
                    lambda k=k: retrieval.retrieve(QueryContext(text, no_context), top_k=k))
                parts.append(("retrieval", k, ns))
                if [e.document_id for e in result.evidence] != rankings[item_id][:k]:
                    prefix_mismatches.add((item_id, k))
            if record:
                samples.append({"pass": pass_index, "item_id": item_id, "boundary": "query_embedding",
                                "k": None, "ns": a_ns})
                samples.extend({"pass": pass_index, "item_id": item_id, "boundary": b, "k": k, "ns": ns}
                               for b, k, ns in parts)

    for p in range(WARMUP_PASSES):
        one_pass(p, record=False)
    order.append("warmup")
    for p in range(MEASURED_PASSES):
        one_pass(p, record=True)
    order.append("measured")
    require(not prefix_mismatches, f"top_k results are not prefixes of the K_max ranking: "
                                   f"{sorted(prefix_mismatches)[:5]}")

    def pick(boundary, k):
        return [s["ns"] for s in samples if s["boundary"] == boundary and s["k"] == k]

    boundaries = {"query_embedding": {"none": latency.summarize(pick("query_embedding", None))},
                  "retrieval": {str(k): latency.summarize(pick("retrieval", k)) for k in K_VALUES}}
    if hybrid is None:
        boundaries["dense_search"] = {str(k): latency.summarize(pick("dense_search", k)) for k in K_VALUES}
    else:
        for name in ("legs_read", "sparse_leg", "fusion"):
            boundaries[name] = {"none": latency.summarize(pick(name, None))}

    peak_rss = latency._proc_status_bytes("VmHWM")
    cuda_peak = None
    others_after = None
    if device == "cuda":
        import torch

        cuda_peak = int(torch.cuda.max_memory_allocated())
        others_after = other_gpu_processes(latency.gpu_processes_snapshot(), os.getpid())
    env = latency.environment(device, gpu_at_start)
    order.append("environment_metadata")
    if env.get("accelerator") != profile["accelerator"]:
        mismatches.append(f"device used is {env.get('accelerator')!r}, not {profile['accelerator']!r}")
    gpu_passed = others_at_start == [] and others_after == []
    if canonical:
        require(not mismatches, f"not the reference environment: {mismatches}")
        require(gpu_passed, f"GPU policy: {GPU_POLICY}; after measurement {others_after}")

    candidate = stack.candidate
    run_id = f"p2-{method.lower()}-{CANDIDATE_SHORT}-{prov['source_revision'][:8]}"
    computation = {
        "protocol": {"path": PROTOCOL, "version": PROTOCOL_VERSION,
                     "sha256": inputs["identities"]["protocol"]["sha256"]},
        "inputs": inputs["identities"],
        "benchmark_series_id": SERIES_ID,
        "candidate": {"candidate_id": candidate.candidate_id, "provider": "local",
                      "model": candidate.model, "version": candidate.revision,
                      "config": asdict(candidate)},
        "candidate_guard": candidate_guard,
        "controls": controls_record(inputs),
        "retrieval": retrieval_record(method),
        "code_constants": constants,
        "components": components,
        "chunks": chunk_check,
        "evaluation": {"evaluable_item_ids": [i["id"] for i in items],
                       "evaluable_item_count": len(items),
                       "excluded_items": excluded, "document_eligibility": eligibility},
        "queries": {item_id: {"sha256": sha256_bytes(text.encode("utf-8"))} for item_id, text in queries},
        "rankings": ranked,
        "legs": legs if hybrid is not None else None,
        "phase1_fidelity": fidelity,
        "k_boundary_ties": k_boundary_ties(ranked, K_VALUES),
        "metrics": serialize_metrics(scores),
    }
    return {
        "schema_version": integrity.RUN_SCHEMA,
        "kind": KIND,
        "run_class": "CANONICAL" if canonical else "DIAGNOSTIC",
        "run_id": run_id,
        "stage": STAGE,
        "method": method,
        "computation": computation,
        "execution": execution,
        "environment_guard": {
            "reference_profile": profile, "observed_before_run": observed,
            "mismatches": mismatches, "gpu_policy": GPU_POLICY,
            "other_gpu_processes_at_start": others_at_start,
            "other_gpu_processes_after_measurement": others_after,
            "passed": not mismatches and gpu_passed,
        },
        "latency": {
            "protocol": {"basis": "retrieval-latency-v0.2 warm protocol (protocol §7.2)",
                         "warmup_passes": WARMUP_PASSES, "measured_passes": MEASURED_PASSES,
                         "percentile_method": "nearest-rank, rank = ceil(p/100 * n), 1-based",
                         "outlier_policy": "none removed; raw samples retained",
                         "representative_boundary": "retrieval",
                         "acceptance_statistic": "max p95 of retrieval over K"},
            "phase_order": order,
            "cold_ns": cold,
            "warm": boundaries,
            "raw_samples": samples,
            "resources": {"host_rss_process_peak_bytes": peak_rss,
                          "cuda_peak_allocated_bytes": cuda_peak},
        },
        "orchestration": {"implementation": "scripts.phase2_runner:run", **reference("scripts/phase2_runner.py")},
        "environment": env,
        "provenance": prov,
    }


def controls_record(inputs) -> dict:
    """Run Manifest §4.3 records for the service P0/C0/S0 this run executed."""
    from dask.composition_root import config
    from dask.knowledge import chunking

    reference_controls = inputs["reference"]["controls"]
    return {
        "parser": {"control_id": "P0",
                   "implementation": "dask.infrastructure.parsing.p0_compatible:P0CompatibleParser",
                   "version": git_blob("src/dask/infrastructure/parsing/p0_compatible.py"),
                   "config": {"reproduces": inputs["p0_control"]["config"],
                              "hwp_python": P0_VENV_PYTHON, "pdftotext": "pdftotext",
                              "parse_timeout_seconds": config.DEFAULT_PARSE_TIMEOUT_SECONDS}},
        "chunking": {"control_id": "C0", "implementation": "dask.knowledge.chunking:chunk_document",
                     "version": git_blob("src/dask/knowledge/chunking.py"),
                     "config": {"chunk_size": chunking.C0_CHUNK_SIZE, "overlap": chunking.C0_OVERLAP,
                                "reproduces": reference_controls["chunking"]["config"],
                                "frozen_payload": {"path": C0_PAYLOAD, "sha256": C0_PAYLOAD_SHA256}}},
        "search_store": {"control_id": "S0",
                         "implementation": "dask.infrastructure.search.in_memory_exact:InMemoryExactSearchIndex",
                         "version": git_blob("src/dask/infrastructure/search/in_memory_exact.py"),
                         "config": {"reproduces": reference_controls["search_store"]["config"]}},
    }


def retrieval_record(method: str) -> dict:
    """Run Manifest §4.5.1 retrieval record; hybrid-only fields null for DENSE."""
    record = {"method": method, "k_values": list(K_VALUES), "k_max": K_MAX,
              "candidate_depth": None, "sparse": None, "fusion": None}
    if method == "HYBRID":
        record.update(
            candidate_depth=FROZEN_HYBRID["candidate_depth"],
            sparse={"scoring_id": FROZEN_HYBRID["scoring_id"],
                    "tokenizer_id": FROZEN_HYBRID["tokenizer_id"],
                    "implementation": "dask.infrastructure.search.bm25:InMemoryBm25Index",
                    "version": git_blob("src/dask/infrastructure/search/bm25.py"),
                    "config": {"k1": FROZEN_HYBRID["k1"], "b": FROZEN_HYBRID["b"],
                               "idf": "ln(1 + (N - df + 0.5) / (df + 0.5))",
                               "unit": "C0 chunk; document score = max chunk score",
                               "tokenizer_implementation": "dask.infrastructure.search.tokenizer:tokenize",
                               "tokenizer_version": git_blob("src/dask/infrastructure/search/tokenizer.py")}},
            fusion={"fusion_id": FROZEN_HYBRID["fusion_id"],
                    "implementation": "dask.ai.retrieval.rrf:ReciprocalRankFusionPolicy",
                    "version": git_blob("src/dask/ai/retrieval/rrf.py"),
                    "config": {"k": FROZEN_HYBRID["rrf_k"], "rank_base": 1,
                               "ordering": "fused score desc, document_id asc"}},
        )
    return record


# ------------------------------------------------------------------ output


def destination(path: Path, canonical: bool) -> Path:
    resolved = Path(path).resolve()
    inside_results = resolved.is_relative_to(RESULTS.resolve())
    if canonical:
        require(resolved.parent == RESULTS.resolve() and integrity.is_allowed_output(
                    integrity.path_label(resolved, ROOT)) and resolved.name.startswith("p2-"),
                "a canonical result lives at evaluation/results/p2-*.json")
    else:
        require(not inside_results, "a diagnostic run must not write into evaluation/results/ "
                                    "(protocol §11.1)")
    if resolved.exists():
        raise FileExistsError(resolved)
    return resolved


def write_result(path: Path, artifact: dict, canonical: bool) -> str:
    """Publish atomically; never replace an existing artifact."""
    return integrity.write_new(destination(path, canonical), canonical_bytes(artifact), ".phase2-")


def execute(method: str, device: str, *, canonical: bool, target: Path, after=None,
            cache_dir: str | None = None, run_fn=None) -> tuple[dict, str]:
    """Snapshot → run → re-verify the snapshot → seal → write (P1-01).

    Nothing is written before the re-check passes, so the artifact can never be
    newer than the source it names.
    """
    destination(target, canonical)  # refuse before any costly work
    snapshot = source_snapshot()
    if canonical:
        require(snapshot_is_clean(snapshot), "canonical run refused: the working tree has "
                                             "uncommitted source changes (protocol §11.1)")
    artifact = (run_fn or run)(method, device, canonical=canonical, snapshot=snapshot,
                               after=after, cache_dir=cache_dir)
    if canonical:
        require(artifact["run_id"] == Path(target).stem, "run_id does not match the target path")
    verify_snapshot_unchanged(snapshot)
    artifact["provenance"]["source_snapshot_reverified_before_publish"] = True
    sealed = integrity.seal_run(artifact)
    try:
        integrity.verify_run(canonical_bytes(sealed), "sealed artifact")
    except integrity.IntegrityError as exc:
        raise Phase2Error(str(exc)) from exc
    return sealed, write_result(target, sealed, canonical)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--method", choices=METHODS, required=True)
    parser.add_argument("--device", choices=("cpu", "cuda"), required=True)
    parser.add_argument("--cache-dir")
    parser.add_argument("--after", metavar="DENSE_RESULT",
                        help="HYBRID only: the DENSE result this run follows (required when canonical)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--canonical", action="store_true",
                      help="clean revision, reference CUDA profile; writes evaluation/results/p2-*.json")
    mode.add_argument("--diagnostic-output", metavar="PATH",
                      help="non-canonical run; PATH must be outside evaluation/results/")
    args = parser.parse_args(argv)
    try:
        canonical = args.canonical
        if canonical:
            revision = git("rev-parse", "HEAD").strip()
            target = RESULTS / f"p2-{args.method.lower()}-{CANDIDATE_SHORT}-{revision[:8]}.json"
        else:
            target = Path(args.diagnostic_output)
        started = time.monotonic()
        artifact, digest = execute(args.method, args.device, canonical=canonical, target=target,
                                   after=args.after, cache_dir=args.cache_dir)
        warm = artifact["latency"]["warm"]["retrieval"]
        at_k = artifact["computation"]["metrics"]["at_k"]
        print(f"{artifact['run_class']} {args.method}: {target} sha256={digest}")
        print("  sufficiency " + " ".join(f"@{k}={at_k[k]['sufficiency']:.4f}" for k in at_k)
              + f" mrr={artifact['computation']['metrics']['mrr']:.4f}")
        print("  retrieval p95 " + " ".join(f"@{k}={v['p95_ms']:.3f}ms" for k, v in warm.items())
              + f" ({time.monotonic() - started:.0f}s)")
        return 0
    except (Phase2Error, integrity.IntegrityError, FileExistsError, OSError, ValueError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
