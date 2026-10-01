"""Phase 2 final retrieval benchmark integrity — DENSE vs HYBRID vs HYBRID_RERANK (M4-7).

Owner protocol: docs/evaluation/phase2-final-retrieval-benchmark-protocol.md.

This is the final series' counterpart of `scripts.phase2_integrity`, which owns
the M4-4 series and is deliberately left byte-unchanged (its tombstone loader
and `verify_run` encode the two-method pair, and the M4-4 comparison hashes its
own source). What is generic there — canonical bytes, digests, seals, atomic
write, run identity — is imported from it, not copied. What this module adds:

  - the final series' identity (schema ids, stage, series, three methods)
  - the protocol's frozen values, as data (§4, §5, §6 of the protocol)
  - `verify_run`: seals + shape + (for a CANONICAL run) every frozen value, the
    clean-source provenance, the environment guard, the latency record recomputed
    from its raw samples and, for HYBRID_RERANK, the rerank trace
  - a failed-series tombstone of its own, under its own directory, so the M4-4
    quarantine directory keeps holding M4-4 tombstones only

Standard library only and Python 3.10 compatible: the evaluation runtime
(`.venv-stage1`) imports it through `scripts.run_manifest`. Nothing here
measures or decides anything; the decision rule lives in
`scripts.phase2_final_comparison`.
"""

from __future__ import annotations

import json
import math
import re
import statistics
from pathlib import Path, PurePosixPath

from scripts import phase2_integrity as base
from scripts.phase2_integrity import (  # noqa: F401 - re-exported: one definition of the generic helpers
    ALLOWED_OUTPUT_PATTERNS,
    FULL_SHA,
    ROOT,
    SHA256,
    IntegrityError,
    canonical_bytes,
    digest,
    git_head,
    is_allowed_output,
    parse,
    path_label,
    require,
    require_head,
    resolve,
    run_identity,
    seal_comparison,
    seal_run,
    sha256_bytes,
    write_new,
)

RUN_SCHEMA = "phase2-final-method-run-v1"
RUN_KIND = "PHASE2_FINAL_METHOD_RUN"
COMPARISON_SCHEMA = "phase2-final-comparison-v1"
COMPARISON_KIND = "PHASE2_FINAL_RETRIEVAL_COMPARISON"
STAGE = "P2_FINAL_RETRIEVAL_COMPARISON"
MANIFEST_SCHEMA = "run-manifest-v0.3"
SERIES_ID = "phase2-final-series-001"
RUN_CLASSES = base.RUN_CLASSES
CANDIDATE_SHORT = base.CANDIDATE_SHORT

DENSE, HYBRID, HYBRID_RERANK = "DENSE", "HYBRID", "HYBRID_RERANK"
# Also the execution order (protocol §10): position = index + 1.
METHODS = (DENSE, HYBRID, HYBRID_RERANK)
# (earlier pipeline, later pipeline): each later one adds stages to the earlier.
PAIRS = ((DENSE, HYBRID), (DENSE, HYBRID_RERANK), (HYBRID, HYBRID_RERANK))
HYBRID_FAMILY = (HYBRID, HYBRID_RERANK)

PROTOCOL = "docs/evaluation/phase2-final-retrieval-benchmark-protocol.md"
PROTOCOL_VERSION = "v1"

# Failed final series are quarantined here (protocol §13), never in the M4-4
# directory whose loader accepts M4-4 tombstones only.
FAILED_RUNS_DIR = "evaluation/failed-runs-p2-final"
TOMBSTONE = "tombstone.json"
TOMBSTONE_SCHEMA = "phase2-final-failed-series-v1"
TOMBSTONE_KIND = "PHASE2_FINAL_FAILED_SERIES"
TOMBSTONE_FIELDS = frozenset({"schema_version", "kind", "source_revision", "benchmark_series_id", "runs",
                              "failure", "canonical_status", "canonical_decision", "rerun_required",
                              "preserved_artifacts"})
RESULTS_DIR = base.RESULTS_DIR

# ------------------------------------------------------------ frozen values
#
# Protocol §4-§6. The M4-7 runner checks these before it loads a model, and
# `verify_run` checks them again on every canonical artifact. They equal the
# values of the committed M4-4 canonical artifacts (tests/test_phase2_final.py
# compares them with those artifacts, not with this file).

FROZEN_INPUTS = {
    "phase1_plan": {"path": "docs/evaluation/retrieval-benchmark-plan.md",
                    "sha256": "96936a902ddef93b20efc34fc9f1d206a9c5338e02887bd650a58b4704399d63"},
    "golden": {"path": "evaluation/datasets/golden-v1.jsonl", "version": "golden-v1",
               "sha256": "99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32"},
    "corpus": {"path": "evaluation/corpus/pilot-v0.1/manifest.jsonl", "version": "pilot-v0.1",
               "sha256": "43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4"},
    "c0_payload": {"path": "evaluation/chunked/pilot-v0.1/c0/chunks/common.json",
                   "sha256": "52ff06618d26f903d56d95a713a6f045d53986c568c47445a4a68afce21a53be"},
    "phase1_reference": {"path": "evaluation/results/stage3-kanana-2-1b-c0-b3e914b1.json",
                         "sha256": "86d17eb9a8d0bc9f040def44691dc8a288c88a33b50e39463d0cd6940e7338f8"},
}
# Present in every canonical run (their bytes are recorded, not pinned here).
RECORDED_INPUTS = ("protocol", "p0_parse_report", "metric_implementation")

CANDIDATE_CONFIG_SHA256 = "b54254d945823a06649168be5a9073a0228009b7d250113ad916e46156d8c541"
K_VALUES = (1, 3, 5)
K_MAX = 7
WARMUP_PASSES = 3
MEASURED_PASSES = 20
LATENCY_TARGET_MS = 100.0  # ADR-001 §4.5 owner decision: warm GPU retrieval p95 <= 100 ms

FROZEN_HYBRID = {
    "scoring_id": "bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1",
    "tokenizer_id": "nfkc-casefold-word-hangul-bigram-v1",
    "k1": 1.2,
    "b": 0.75,
    "fusion_id": "rrf-k=60",
    "rrf_k": 60,
    "candidate_depth": 20,
}

# Protocol §5.3. `version` is the adapter's `git-blob:<sha1>` and is recorded,
# not pinned: it follows the source revision the run executes.
FROZEN_RERANKER = {
    "reranker_id": "bge-reranker-v2-m3",
    "provider": "local",
    "model": "BAAI/bge-reranker-v2-m3",
    "revision": "953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e",
    "implementation": "dask.infrastructure.reranking.transformers_bge:TransformersBgeReranker",
    "config": {
        "dtype": "float16",
        "device": "cuda",
        "max_pair_tokens": 2048,
        "truncation": False,
        "trust_remote_code": False,
        "local_files_only": True,
        "score_semantics": "raw-logit-higher-is-better",
        "input_semantics": "query-and-representative-passage-pair",
    },
}
GIT_BLOB = re.compile(r"git-blob:[0-9a-f]{40}")

PHASE_ORDER = {
    DENSE: ["model_load", "corpus_load_and_indexing", "first_retrieval_after_ready", "quality_pass",
            "warmup", "measured", "environment_metadata"],
    HYBRID: ["model_load", "corpus_load_and_indexing", "first_retrieval_after_ready", "quality_pass",
             "warmup", "measured", "environment_metadata"],
    # The production wiring loads the reranker before the embedding model.
    HYBRID_RERANK: ["reranker_load", "model_load", "corpus_load_and_indexing",
                    "first_retrieval_after_ready", "quality_pass", "warmup", "measured",
                    "environment_metadata"],
}
COLD_KEYS = {
    DENSE: {"model_load", "corpus_load_and_indexing", "first_retrieval_after_ready"},
    HYBRID: {"model_load", "corpus_load_and_indexing", "first_retrieval_after_ready"},
    HYBRID_RERANK: {"reranker_load", "model_load", "corpus_load_and_indexing",
                    "first_retrieval_after_ready"},
}
# warm boundary -> the k values it is measured at (None: one summary under "none").
WARM_BOUNDARIES = {
    DENSE: {"query_embedding": (None,), "dense_search": K_VALUES, "retrieval": K_VALUES},
    HYBRID: {"query_embedding": (None,), "legs_read": (None,), "sparse_leg": (None,),
             "fusion": (None,), "retrieval": K_VALUES},
    HYBRID_RERANK: {"query_embedding": (None,), "legs_read": (None,), "sparse_leg": (None,),
                    "fusion": (None,), "rerank": (None,), "retrieval": K_VALUES},
}


def compact_sha256(config) -> str:
    """Run Manifest Spec §10.1 candidate-config hash: compact sorted UTF-8 JSON, no newline."""
    return sha256_bytes(json.dumps(config, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                                   allow_nan=False).encode("utf-8"))


# ------------------------------------------------------------------ naming


def slug(method: str) -> str:
    require(method in METHODS, f"unknown method {method!r}")
    return method.lower().replace("_", "-")


def run_id_for(method: str, revision: str) -> str:
    return f"p2-final-{slug(method)}-{CANDIDATE_SHORT}-{revision[:8]}"


def comparison_name(revision: str) -> str:
    return f"p2-final-comparison-{revision[:8]}.json"


# ----------------------------------------------------------- the schema
#
# The one place the field set of a final method run is written down. The runner
# builds artifacts through `build_computation` / `build_run`, and `verify_run`
# rejects any artifact whose field set differs, so a builder and a verifier can
# not drift into two schemas.

COMPUTATION_FIELDS = ("protocol", "inputs", "candidate", "candidate_guard", "controls", "retrieval",
                      "code_constants", "components", "chunks", "evaluation", "queries", "rankings", "legs",
                      "reranking", "phase1_fidelity", "k_boundary_ties", "metrics")
RUN_FIELDS = ("schema_version", "kind", "run_class", "run_id", "stage", "method", "computation", "execution",
              "environment_guard", "latency", "orchestration", "environment", "provenance")
LATENCY_FIELDS = ("protocol", "phase_order", "cold_ns", "warm", "raw_samples", "resources")


def latency_protocol_record() -> dict:
    """The warm-latency protocol (protocol §8.1), recorded verbatim in every run."""
    return {"basis": "retrieval-latency-v0.2 warm protocol (final protocol §8)",
            "warmup_passes": WARMUP_PASSES, "measured_passes": MEASURED_PASSES,
            "percentile_method": "nearest-rank, rank = ceil(p/100 * n), 1-based",
            "outlier_policy": "none removed; raw samples retained",
            "representative_boundary": "retrieval",
            "acceptance_statistic": "max p95 of retrieval over K"}


def build_computation(**parts) -> dict:
    """The sealed `computation` of a run; `benchmark_series_id` is the series' own, never passed in."""
    require(set(parts) == set(COMPUTATION_FIELDS),
            f"computation fields must be exactly {sorted(COMPUTATION_FIELDS)}")
    return {**parts, "benchmark_series_id": SERIES_ID}


def build_run(*, method, run_class, computation, execution, environment_guard, latency, orchestration,
              environment, provenance) -> dict:
    """An unsealed method-run artifact. `seal_run` adds the two digests."""
    require(method in METHODS and run_class in RUN_CLASSES, "unknown method or run_class")
    return {"schema_version": RUN_SCHEMA, "kind": RUN_KIND, "run_class": run_class,
            "run_id": run_id_for(method, provenance["source_revision"]), "stage": STAGE, "method": method,
            "computation": computation, "execution": execution, "environment_guard": environment_guard,
            "latency": latency, "orchestration": orchestration, "environment": environment,
            "provenance": provenance}


# ----------------------------------------------------------------- latency


def nearest_rank(ordered, p):
    """Protocol §8: value at 1-based rank ceil(p/100 * n)."""
    return ordered[max(1, math.ceil(p / 100 * len(ordered))) - 1]


def summarize_ms(samples_ns) -> dict:
    """The same statistics `scripts.retrieval_latency.summarize` reports (Python 3.10-safe)."""
    ordered = sorted(samples_ns)
    ms = lambda value: value / 1e6  # noqa: E731
    return {"count": len(ordered), "min_ms": ms(ordered[0]), "p50_ms": ms(nearest_rank(ordered, 50)),
            "p95_ms": ms(nearest_rank(ordered, 95)), "mean_ms": ms(statistics.fmean(ordered)),
            "max_ms": ms(ordered[-1])}


def _latency_errors(artifact: dict, items: list, method: str) -> list[str]:
    latency = artifact.get("latency")
    if not isinstance(latency, dict):
        return ["latency record is missing"]
    errors = []
    if set(latency) != set(LATENCY_FIELDS):
        return [f"latency fields must be exactly {sorted(LATENCY_FIELDS)}"]
    protocol = latency.get("protocol") or {}
    if (protocol.get("warmup_passes"), protocol.get("measured_passes")) != (WARMUP_PASSES, MEASURED_PASSES):
        errors.append(f"latency passes are not warmup {WARMUP_PASSES} / measured {MEASURED_PASSES}")
    elif protocol != latency_protocol_record():
        errors.append("latency.protocol is not the protocol's warm-latency record")
    if latency.get("phase_order") != PHASE_ORDER[method]:
        errors.append(f"latency phase_order is not {PHASE_ORDER[method]}")
    cold = latency.get("cold_ns")
    if not isinstance(cold, dict) or set(cold) != COLD_KEYS[method]:
        errors.append(f"cold_ns must hold exactly {sorted(COLD_KEYS[method])}")
    samples, warm = latency.get("raw_samples"), latency.get("warm")
    if not isinstance(samples, list) or not isinstance(warm, dict):
        return errors + ["latency raw samples or warm summaries are missing"]
    expected = WARM_BOUNDARIES[method]
    if set(warm) != set(expected):
        errors.append(f"warm boundaries must be exactly {sorted(expected)}")
        return errors
    per_query = sum(len(ks) for ks in expected.values())
    if len(samples) != MEASURED_PASSES * len(items) * per_query:
        errors.append(f"raw sample count {len(samples)} is not {MEASURED_PASSES} passes x {len(items)} "
                      f"items x {per_query} boundaries")
        return errors
    keys = set()
    for sample in samples:
        if not (isinstance(sample, dict) and set(sample) == {"pass", "item_id", "boundary", "k", "ns"}
                and isinstance(sample["ns"], int) and not isinstance(sample["ns"], bool) and sample["ns"] >= 0):
            return errors + ["a raw latency sample is malformed"]
        keys.add((sample["pass"], sample["item_id"], sample["boundary"], sample["k"]))
    complete = {(p, item, boundary, k) for p in range(MEASURED_PASSES) for item in items
                for boundary, ks in expected.items() for k in ks}
    if keys != complete:
        errors.append("raw latency samples are not exactly passes x items x boundaries")
        return errors
    for boundary, ks in expected.items():
        recorded = warm[boundary]
        if not isinstance(recorded, dict) or set(recorded) != {"none" if k is None else str(k) for k in ks}:
            errors.append(f"warm.{boundary} must be keyed by {[('none' if k is None else str(k)) for k in ks]}")
            continue
        for k in ks:
            label = "none" if k is None else str(k)
            rows = [s["ns"] for s in samples if s["boundary"] == boundary and s["k"] == k]
            recomputed = summarize_ms(rows)
            stored = recorded[label]
            if not isinstance(stored, dict) or any(stored.get(f) != v for f, v in recomputed.items()):
                errors.append(f"warm.{boundary}.{label} does not recompute from the raw samples")
    return errors


# ------------------------------------------------------------- run checks


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _retrieval_shape_errors(method: str, retrieval: dict) -> list[str]:
    """Run Manifest Spec §4.5.2: the per-method null invariants."""
    if not isinstance(retrieval, dict):
        return ["computation.retrieval is not an object"]
    errors = []
    required = {"method", "k_values", "k_max", "candidate_depth", "sparse", "fusion", "reranker"}
    if set(retrieval) != required:
        return [f"retrieval record must hold exactly {sorted(required)}"]
    hybrid_parts = ("candidate_depth", "sparse", "fusion")
    if method == DENSE:
        errors += [f"DENSE must record retrieval.{f} = null" for f in hybrid_parts + ("reranker",)
                   if retrieval[f] is not None]
    else:
        errors += [f"{method} requires retrieval.{f}" for f in hybrid_parts if retrieval[f] is None]
        if method == HYBRID and retrieval["reranker"] is not None:
            errors.append("HYBRID must record retrieval.reranker = null")
        if method == HYBRID_RERANK and retrieval["reranker"] is None:
            errors.append("HYBRID_RERANK requires retrieval.reranker")
    return errors


def _frozen_errors(artifact: dict) -> list[str]:
    """Protocol §4-§6 values of a CANONICAL run; nothing here is read from the run's own claims."""
    c, method = artifact["computation"], artifact["method"]
    errors = []

    def expect(condition, message):
        if not condition:
            errors.append(message)

    inputs = c.get("inputs") or {}
    for name, frozen in FROZEN_INPUTS.items():
        recorded = inputs.get(name) or {}
        expect(all(recorded.get(f) == v for f, v in frozen.items()), f"inputs.{name} differs from the protocol")
    expect(all(name in inputs for name in RECORDED_INPUTS), f"inputs must also record {list(RECORDED_INPUTS)}")
    protocol = c.get("protocol") or {}
    expect(protocol.get("path") == PROTOCOL and protocol.get("version") == PROTOCOL_VERSION
           and isinstance(protocol.get("sha256"), str) and SHA256.fullmatch(protocol["sha256"]) is not None,
           "computation.protocol is not this protocol's path / version / SHA-256")
    expect(protocol.get("sha256") == (inputs.get("protocol") or {}).get("sha256"),
           "computation.protocol and inputs.protocol disagree")
    expect(c.get("benchmark_series_id") == SERIES_ID, f"benchmark_series_id is not {SERIES_ID}")
    retrieval = c["retrieval"]
    expect(retrieval["k_values"] == list(K_VALUES) and retrieval["k_max"] == K_MAX,
           f"K / K_max are not {list(K_VALUES)} / {K_MAX}")
    expect(c.get("code_constants") == FROZEN_HYBRID, "code_constants differ from protocol §5")
    expect((c.get("candidate_guard") or {}).get("config_sha256") == CANDIDATE_CONFIG_SHA256
           and (c.get("candidate_guard") or {}).get("exact_match") is True,
           "the embedding candidate is not the Phase 1 accepted configuration")
    expect((c.get("chunks") or {}).get("matches_frozen_c0_payload") is True,
           "indexed chunks do not match the frozen C0 payload")
    expect(all((fid or {}).get("all_match") is True for fid in (c.get("phase1_fidelity") or {"": None}).values()),
           "the dense ranking does not equal the Phase 1 reference")
    expect(len((c.get("evaluation") or {}).get("evaluable_item_ids") or []) > 0, "no evaluable item")
    if method in HYBRID_FAMILY:
        sparse, fusion = retrieval["sparse"], retrieval["fusion"]
        expect(retrieval["candidate_depth"] == FROZEN_HYBRID["candidate_depth"],
               "candidate_depth differs from protocol §5")
        expect(sparse["scoring_id"] == FROZEN_HYBRID["scoring_id"]
               and sparse["tokenizer_id"] == FROZEN_HYBRID["tokenizer_id"]
               and sparse["config"].get("k1") == FROZEN_HYBRID["k1"]
               and sparse["config"].get("b") == FROZEN_HYBRID["b"], "the BM25 record differs from protocol §5")
        expect(fusion["fusion_id"] == FROZEN_HYBRID["fusion_id"]
               and fusion["config"].get("k") == FROZEN_HYBRID["rrf_k"], "the RRF record differs from protocol §5")
    if method == HYBRID_RERANK:
        errors += _reranker_record_errors(retrieval["reranker"])
        components = c.get("components") or {}
        expect(components.get("mode") == method and components.get("reranker") == {
            "class": FROZEN_RERANKER["implementation"], "model": FROZEN_RERANKER["model"],
            "revision": FROZEN_RERANKER["revision"], "device": "cuda", "dtype": "float16",
            "max_pair_tokens": FROZEN_RERANKER["config"]["max_pair_tokens"]},
            "components do not record the production reranker the protocol freezes")
    elif method in METHODS:
        expect((c.get("components") or {}).get("reranker") is None, f"{method} must not record a reranker")
    guard = artifact.get("environment_guard") or {}
    expect(guard.get("passed") is True and guard.get("mismatches") == [],
           "the reference-environment and GPU guard did not pass")
    provenance = artifact.get("provenance") or {}
    snapshot = provenance.get("source_snapshot") or {}
    revision = provenance.get("source_revision")
    expect(isinstance(revision, str) and FULL_SHA.fullmatch(revision) is not None,
           "source_revision is not a full lowercase Git SHA")
    expect(provenance.get("working_tree_dirty") is False and snapshot.get("head") == revision
           and not (snapshot.get("tracked") or {}).get("paths") and not (snapshot.get("staged") or {}).get("paths")
           and snapshot.get("untracked") == [], "a canonical run needs a clean source snapshot at its HEAD")
    expect(provenance.get("source_snapshot_reverified_before_publish") is True,
           "the source snapshot was not re-verified before publication")
    return errors


def _reranker_record_errors(record) -> list[str]:
    """The reranker record of a canonical run equals protocol §5.3 (version aside)."""
    if not isinstance(record, dict):
        return ["retrieval.reranker is not an object"]
    expected = dict(FROZEN_RERANKER)
    errors = [f"retrieval.reranker.{field} differs from the protocol" for field, value in expected.items()
              if record.get(field) != value or type(record.get(field)) is not type(value)]
    if set(record) != set(expected) | {"version"}:
        errors.append(f"retrieval.reranker fields must be exactly {sorted(set(expected) | {'version'})}")
    version = record.get("version")
    if not (isinstance(version, str) and GIT_BLOB.fullmatch(version)):
        errors.append("retrieval.reranker.version is not a git-blob identity")
    config = record.get("config")
    if isinstance(config, dict):
        for key, value in FROZEN_RERANKER["config"].items():
            if config.get(key) != value or type(config.get(key)) is not type(value):
                errors.append(f"retrieval.reranker.config.{key} differs from the protocol")
    return errors


def check_rerank_trace(artifact: dict) -> list[str]:
    """The HYBRID_RERANK ranking is exactly the rerank order of its recorded candidates.

    Protocol §5.4: order = reranker score descending, an exact tie keeps the fused
    order; the final score is the reranker's raw score. Recomputing it here means a
    ranking that the recorded scores do not produce cannot be sealed as canonical.
    """
    c = artifact["computation"]
    trace = c.get("reranking")
    if not isinstance(trace, dict) or not isinstance(trace.get("per_item"), dict):
        return ["HYBRID_RERANK records no reranking trace"]
    ids = c["evaluation"]["evaluable_item_ids"]
    if set(trace["per_item"]) != set(ids):
        return ["the reranking trace does not cover exactly the evaluable items"]
    errors = []
    for item in ids:
        rows = trace["per_item"][item]
        fields = {"document_id", "chunk_id", "fused_rank", "fused_score", "passage_sha256", "rerank_score",
                  "rerank_rank"}
        if not (isinstance(rows, list) and rows and all(isinstance(r, dict) and set(r) == fields for r in rows)):
            errors.append(f"{item}: malformed rerank trace rows")
            continue
        if [r["fused_rank"] for r in rows] != list(range(1, len(rows) + 1)):
            errors.append(f"{item}: fused_rank is not 1..{len(rows)} in order")
            continue
        if len({r["document_id"] for r in rows}) != len(rows):
            errors.append(f"{item}: a document is recorded twice")
            continue
        if not all(_is_number(r["rerank_score"]) and _is_number(r["fused_score"])
                   and isinstance(r["passage_sha256"], str) and SHA256.fullmatch(r["passage_sha256"])
                   for r in rows):
            errors.append(f"{item}: a rerank score or passage hash is invalid")
            continue
        order = sorted(range(len(rows)), key=lambda i: (-rows[i]["rerank_score"], i))
        if [rows[i]["rerank_rank"] for i in order] != list(range(1, len(rows) + 1)):
            errors.append(f"{item}: rerank_rank is not the (score desc, fused order) rank")
            continue
        expected = [(rows[i]["document_id"], rows[i]["chunk_id"], rows[i]["rerank_score"]) for i in order][:K_MAX]
        actual = [(r["document_id"], r["chunk_id"], r["score"]) for r in c["rankings"][item]]
        if actual != expected:
            errors.append(f"{item}: the final ranking is not the rerank order of the recorded candidates")
    return errors


def _shape_errors(artifact: dict, method: str) -> list[str]:
    c = artifact["computation"]
    if set(c) != set(COMPUTATION_FIELDS) | {"benchmark_series_id"}:
        return [f"computation fields must be exactly {sorted(set(COMPUTATION_FIELDS) | {'benchmark_series_id'})}"]
    errors = _retrieval_shape_errors(method, c.get("retrieval"))
    evaluation = c.get("evaluation") or {}
    ids = evaluation.get("evaluable_item_ids")
    if not (isinstance(ids, list) and ids and ids == sorted(ids) and len(set(ids)) == len(ids)
            and evaluation.get("evaluable_item_count") == len(ids)):
        return errors + ["evaluation.evaluable_item_ids is not a sorted, unique, counted list"]
    rankings = c.get("rankings")
    if not (isinstance(rankings, dict) and set(rankings) == set(ids)
            and all(isinstance(rows, list) and len(rows) == K_MAX for rows in rankings.values())):
        return errors + [f"rankings must hold {K_MAX} documents for each evaluable item"]
    legs, trace = c.get("legs"), c.get("reranking")
    if method == DENSE:
        if legs is not None:
            errors.append("DENSE must record legs = null")
    elif not (isinstance(legs, dict) and set(legs) == set(ids)
              and all(isinstance(leg, dict) and set(leg) == {"dense", "sparse"} for leg in legs.values())):
        errors.append(f"{method} must record both legs for each evaluable item")
    if method == HYBRID_RERANK:
        errors += check_rerank_trace(artifact) if isinstance(trace, dict) else ["HYBRID_RERANK requires reranking"]
    elif trace is not None:
        errors.append(f"{method} must record reranking = null")
    metrics = c.get("metrics") or {}
    at_k = metrics.get("at_k") or {}
    if not (metrics.get("evaluable_item_ids") == ids and set(at_k) == {str(k) for k in K_VALUES}
            and _is_number(metrics.get("mrr"))
            and all(set(row.get("per_item", {})) == set(ids) for row in at_k.values())):
        errors.append("metrics do not cover the K set and the evaluable items")
    errors += _latency_errors(artifact, ids, method) if not errors else []
    execution = artifact.get("execution") or {}
    if not (execution.get("series_id") == c.get("benchmark_series_id")
            and execution.get("method_order") == list(METHODS)
            and execution.get("position") == METHODS.index(method) + 1):
        errors.append("execution record does not place this method in the frozen order")
    if (execution.get("predecessor") is None) != (method == METHODS[0]) and artifact["run_class"] == "CANONICAL":
        errors.append("a canonical run names its predecessor unless it is the first")
    return errors


def verify_run(data: bytes, label: str = "final method run") -> dict:
    """Parse one final method run, verify its seals, shape and (if canonical) frozen values."""
    artifact = parse(data, label)
    require(artifact.get("schema_version") == RUN_SCHEMA, f"{label}: schema_version is not {RUN_SCHEMA}")
    require(artifact.get("kind") == RUN_KIND and artifact.get("stage") == STAGE,
            f"{label}: not a {RUN_KIND} of stage {STAGE}")
    method = artifact.get("method")
    require(method in METHODS, f"{label}: unknown method {method!r}")
    require(artifact.get("run_class") in RUN_CLASSES, f"{label}: unknown run_class")
    computation = artifact.get("computation")
    require(isinstance(computation, dict), f"{label}: computation missing")
    require(artifact.get("computation_sha256") == digest(computation),
            f"{label}: computation_sha256 does not match the computation payload")
    body = {k: v for k, v in artifact.items() if k != "payload_sha256"}
    require(artifact.get("payload_sha256") == digest(body), f"{label}: payload_sha256 does not match the artifact")
    require((computation.get("retrieval") or {}).get("method") == method,
            f"{label}: method differs from computation.retrieval.method")
    revision = (artifact.get("provenance") or {}).get("source_revision") or ""
    require(artifact.get("run_id") == run_id_for(method, revision),
            f"{label}: run_id does not name its method and source revision")
    errors = [f"run fields must be exactly {sorted(RUN_FIELDS)}"] if set(artifact) != set(RUN_FIELDS) | {
        "computation_sha256", "payload_sha256"} else _shape_errors(artifact, method)
    if artifact["run_class"] == "CANONICAL" and not errors:
        errors = _frozen_errors(artifact)
    require(not errors, f"{label}: " + "; ".join(errors))
    return artifact


# ---------------------------------------------------- canonical admission


def protocol_status(root: Path = ROOT) -> str:
    """The protocol's own `Status:` word. A canonical comparison needs FROZEN."""
    text = (Path(root) / PROTOCOL).read_text(encoding="utf-8")
    found = re.findall(r"^Status:[ \t]*(\S+)[ \t]*\([^()\s]+\)[ \t]*$", text, re.MULTILINE)
    require(len(found) == 1, f"{PROTOCOL} must declare exactly one Status line")
    return found[0]


def protocol_identity(root: Path = ROOT) -> dict:
    """The protocol as it is on disk now: path, declared version and status, SHA-256 of its bytes.

    Nothing about the protocol is a constant here: the `FROZEN` commit changes its
    bytes, so the hash a run records is always read from the file the run executes.
    """
    data = (Path(root) / PROTOCOL).read_bytes()
    text = data.decode("utf-8")
    found = re.findall(r"^Status:[ \t]*(\S+)[ \t]*\(([^()\s]+)\)[ \t]*$", text, re.MULTILINE)
    require(len(found) == 1, f"{PROTOCOL} must declare exactly one Status line")
    return {"path": PROTOCOL, "version": found[0][1], "status": found[0][0], "sha256": sha256_bytes(data)}


def require_frozen_protocol(root: Path = ROOT) -> None:
    status = protocol_status(root)
    require(status == "FROZEN", f"canonical admission needs {PROTOCOL} Status FROZEN, not {status}")


def load_tombstone(directory: Path, root: Path = ROOT) -> dict:
    """Parse and check one failed final series; any defect is an error (fail closed)."""
    directory = Path(directory)
    path = directory / TOMBSTONE
    label = path_label(path, root)
    require(path.is_file(), f"{label}: failed-series directory has no {TOMBSTONE}")
    tombstone = parse(path.read_bytes(), label)
    require(set(tombstone) == TOMBSTONE_FIELDS, f"{label}: fields must be exactly {sorted(TOMBSTONE_FIELDS)}")
    require(tombstone["schema_version"] == TOMBSTONE_SCHEMA and tombstone["kind"] == TOMBSTONE_KIND,
            f"{label}: not a {TOMBSTONE_SCHEMA} {TOMBSTONE_KIND}")
    revision, series = tombstone["source_revision"], tombstone["benchmark_series_id"]
    require(isinstance(revision, str) and FULL_SHA.fullmatch(revision) is not None,
            f"{label}: source_revision is not a full lowercase Git SHA")
    require(directory.name == revision[:8], f"{label}: directory is not named after source_revision[:8]")
    require(isinstance(series, str) and series != "", f"{label}: benchmark_series_id is empty")
    require(tombstone["canonical_status"] == "REJECTED" and tombstone["canonical_decision"] is None
            and tombstone["rerun_required"] == "FULL",
            f"{label}: a failed series is REJECTED, has no canonical decision and requires a FULL rerun")
    failure = tombstone["failure"]
    require(isinstance(failure, dict) and set(failure) == {"stage", "gate", "reason"}
            and all(isinstance(v, str) and v for v in failure.values()),
            f"{label}: failure must be non-empty stage, gate and reason")
    preserved = tombstone["preserved_artifacts"]
    require(isinstance(preserved, dict) and preserved, f"{label}: preserved_artifacts is empty")
    for name, expected in preserved.items():
        require(isinstance(expected, str) and SHA256.fullmatch(expected) is not None,
                f"{label}: preserved artifact {name!r} has no SHA-256")
        require(PurePosixPath(name).name == name and not name.startswith(".") and name != TOMBSTONE,
                f"{label}: preserved artifact {name!r} is not a file of this directory")
        artifact = directory / name
        require(artifact.is_file() and sha256_bytes(artifact.read_bytes()) == expected,
                f"{label}: preserved artifact {name} is missing or its bytes changed")
    unlisted = sorted(p.name for p in directory.iterdir()
                      if p.name not in preserved and p.name not in (TOMBSTONE, "README.md"))
    require(not unlisted, f"{label}: files not recorded in preserved_artifacts: {unlisted}")
    runs = tombstone["runs"]
    require(isinstance(runs, dict) and set(runs) == set(METHODS), f"{label}: runs must name {list(METHODS)}")
    for method, run in runs.items():
        require(isinstance(run, dict) and set(run) == {"run_id", "result"}, f"{label}: {method} run is malformed")
        require(run["run_id"] == run_id_for(method, revision),
                f"{label}: {method} run_id does not name its method and source revision")
        # A run that crashed before publishing has no result; one that did must preserve it.
        require(run["result"] is None or run["result"] in preserved,
                f"{label}: {method} result is not a preserved artifact")
    _bind_preserved(directory, tombstone, label)
    return tombstone


def _bind_preserved(directory: Path, tombstone: dict, label: str) -> None:
    """The tombstone's identity must be the identity its preserved results carry."""
    revision, series, runs = tombstone["source_revision"], tombstone["benchmark_series_id"], tombstone["runs"]

    def bind(condition, detail):
        require(condition, f"{label}: invalid failed-series tombstone: artifact identity does not match: {detail}")

    allowed = {f"p2-final-comparison-{revision[:8]}.json"}
    for method in METHODS:
        allowed |= {f"{run_id_for(method, revision)}.json", f"run-{run_id_for(method, revision)}.yaml"}
    bind(set(tombstone["preserved_artifacts"]) <= allowed,
         f"preserved_artifacts may only name {sorted(allowed)}")
    previous = None
    for position, method in enumerate(METHODS, 1):
        name = runs[method]["result"]
        if name is None:
            previous = None
            continue
        bind(name == f"{run_id_for(method, revision)}.json", f"{method} result is {name}")
        data = (directory / name).read_bytes()
        try:
            artifact = verify_run(data, f"preserved {name}")
        except IntegrityError as exc:
            raise IntegrityError(f"{label}: invalid failed-series tombstone: {exc}") from exc
        where = f"{method} result {name}"
        bind(artifact["method"] == method and artifact["run_id"] == runs[method]["run_id"], f"{where} identity")
        bind(artifact["provenance"]["source_revision"] == revision, f"{where} source_revision")
        bind(artifact["computation"]["benchmark_series_id"] == series, f"{where} benchmark_series_id")
        bind(artifact["execution"]["position"] == position, f"{where} position")
        if artifact["execution"]["predecessor"] is not None:
            bind(previous is not None and artifact["execution"]["predecessor"] == previous,
                 f"{where} predecessor is not the preserved {METHODS[position - 2]} run")
        previous = run_identity(f"{RESULTS_DIR}/{name}", data, artifact)


def rejected_series(root: Path = ROOT) -> dict:
    """{(source_revision, benchmark_series_id): tombstone path} for every failed final series."""
    base_dir = Path(root) / FAILED_RUNS_DIR
    if not base_dir.exists():
        return {}
    require(base_dir.is_dir(), f"{FAILED_RUNS_DIR} is not a directory")
    rejected = {}
    for entry in sorted(base_dir.iterdir()):
        require(entry.is_dir(), f"{path_label(entry, root)}: only failed-series directories belong in "
                                f"{FAILED_RUNS_DIR}")
        tombstone = load_tombstone(entry, root)
        rejected[(tombstone["source_revision"], tombstone["benchmark_series_id"])] = \
            path_label(entry / TOMBSTONE, root)
    return rejected


def require_admissible(revision: str, series_id: str, root: Path = ROOT, rejected: dict | None = None):
    rejected = rejected_series(root) if rejected is None else rejected
    tombstone = rejected.get((revision, series_id))
    require(tombstone is None,
            f"source revision {revision} was previously rejected by a failed final series "
            f"({series_id}, {tombstone}); a full rerun from a new clean revision is required")
