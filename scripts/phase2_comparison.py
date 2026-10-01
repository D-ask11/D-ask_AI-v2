"""Phase 2 Dense vs Hybrid comparison — protocol §8-§10 (M4-4).

Reads two `PHASE2_METHOD_RUN` result artifacts (A = DENSE, B = HYBRID) and
writes one comparison artifact. It recomputes no retrieval and no metric:
aggregates and per-item values are read from each run, which computed them with
the one Phase 1 metric implementation. What this module adds is only what the
protocol pre-registers on top of them: deltas, the per-query WIN / TIE / LOSS /
MIXED dominance classification, Golden-metadata slices, hard-negative /
temporal observations and the mechanical §10 decision.

It refuses (fail closed) to compare runs that differ in anything but the
method: protocol, inputs, embedding, controls, K, partition, query text or
source snapshot. A canonical comparison is also refused unless both runs passed
the reference-environment and GPU-process guard, their hardware and runtime are
identical, and B names A as its predecessor (A → B, protocol §7.2). Only a
diagnostic comparison may record `latency_comparable = false` and continue.

Input files are verified through `scripts.phase2_integrity` before use, and the
comparison is sealed (`comparison_sha256`). `verify_comparison` re-checks the
seal and recomputes the whole comparison from its inputs (P1-04). That
verification holds for any artifact, a quarantined failed series included;
writing a canonical comparison additionally passes `admit` (current HEAD equals
the runs' source revision, and no failed-series tombstone rejects it).

Standard library only (Python 3.10+):
    .venv/bin/python -m scripts.phase2_comparison --dense A.json --hybrid B.json --output C.json
    .venv/bin/python -m scripts.phase2_comparison --verify C.json
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

from scripts import golden_tools
from scripts import phase2_integrity as integrity
from scripts import stage2_metrics as metrics

KIND = integrity.COMPARISON_KIND
K_VALUES = (1, 3, 5)  # protocol §4; every input run must have been evaluated at exactly these
LATENCY_TARGET_MS = 100.0  # ADR-001 §4.5 owner decision: warm GPU retrieval p95 <= 100 ms
# Fields that must be byte-equal for A and B to be the same comparison (protocol §4).
SHARED_COMPUTATION = ("protocol", "inputs", "benchmark_series_id", "candidate", "controls",
                      "code_constants", "chunks", "evaluation", "queries")
SHARED_ENVIRONMENT = ("os", "architecture", "cpu", "logical_cpus", "memory_total_bytes", "python",
                      "dependency_lock", "packages", "torch_num_threads",
                      "torch_num_interop_threads", "device", "accelerator", "accelerator_detail",
                      "pdftotext")


class ComparisonError(integrity.IntegrityError):
    pass


def require(condition, message):
    if not condition:
        raise ComparisonError(message)


def load(path: Path, root: Path) -> tuple[dict, dict]:
    """P1-04: a method run is used only after its bytes and seals verify."""
    data = Path(path).read_bytes()
    artifact = integrity.verify_run(data, str(path))
    return artifact, integrity.run_identity(integrity.path_label(path, root), data, artifact)


# ---------------------------------------------------------------- fairness


def check_execution_chain(a: dict, b: dict, identity_a: dict, canonical: bool) -> str:
    """Protocol §7.2: B recorded A's exact bytes before it ran; A has no predecessor."""
    ea, eb = a["execution"], b["execution"]
    require(ea["position"] == 1 and ea["predecessor"] is None, "A is not the first run of the pair")
    require(eb["position"] == 2, "B is not the second run of the pair")
    require(ea["series_id"] == eb["series_id"] and ea["method_order"] == eb["method_order"],
            "A and B belong to different execution series")
    if eb["predecessor"] is None:
        require(not canonical, "canonical B does not name its predecessor A")
        return "UNVERIFIED (diagnostic run without --after)"
    require(eb["predecessor"] == identity_a, "B's recorded predecessor is not this A result")
    return "VERIFIED"


def check_same_conditions(a: dict, b: dict, identity_a: dict) -> dict:
    require(a["method"] == "DENSE" and b["method"] == "HYBRID", "A must be DENSE and B HYBRID")
    require(a["run_class"] == b["run_class"], "a canonical and a diagnostic run are not compared")
    canonical = a["run_class"] == "CANONICAL"
    ca, cb = a["computation"], b["computation"]
    differing = [f for f in SHARED_COMPUTATION if ca[f] != cb[f]]
    require(not differing, f"A and B differ beyond the method: {differing}")
    for field in ("k_values", "k_max"):
        require(ca["retrieval"][field] == cb["retrieval"][field], f"retrieval.{field} differs")
    require(ca["retrieval"]["k_values"] == list(K_VALUES), f"evaluation K is not {list(K_VALUES)}")
    pa, pb = a["provenance"], b["provenance"]
    require(pa["source_revision"] == pb["source_revision"]
            and pa["working_tree_dirty"] == pb["working_tree_dirty"]
            and pa["source_snapshot"] == pb["source_snapshot"],
            "A and B ran from different source (protocol §4)")
    if canonical:
        require(not pa["working_tree_dirty"], "a canonical pair must come from a clean tree")
    chain = check_execution_chain(a, b, identity_a, canonical)
    # B's dense leg is A's control; the two must agree exactly.
    a_rank = {i: [r["document_id"] for r in rows] for i, rows in ca["rankings"].items()}
    leg = {i: [r["document_id"] for r in row["dense"]] for i, row in cb["legs"].items()}
    differing_items = sorted(i for i in a_rank if a_rank[i] != leg.get(i))
    require(not differing_items, f"B's dense leg differs from A's ranking for {differing_items}")
    env_diff = [f for f in SHARED_ENVIRONMENT if a["environment"].get(f) != b["environment"].get(f)]
    guards = {"A": a["environment_guard"]["passed"], "B": b["environment_guard"]["passed"]}
    profiles_equal = a["environment_guard"]["reference_profile"] == b["environment_guard"]["reference_profile"]
    if canonical:
        # P1-02: a canonical comparison never continues on a mismatched environment.
        require(not env_diff, f"canonical A and B ran in different environments: {env_diff}")
        require(all(guards.values()) and profiles_equal,
                f"canonical runs must both pass the reference-environment and GPU guard: {guards}")
    return {
        "shared_computation_fields": list(SHARED_COMPUTATION),
        "source_revision": pa["source_revision"],
        "working_tree_dirty": pa["working_tree_dirty"],
        "b_dense_leg_equals_a_ranking": True,
        "execution_chain": chain,
        "environment_guard_passed": guards,
        "environment_differences": env_diff,
        "latency_comparable": not env_diff and all(guards.values()) and profiles_equal,
        "other_gpu_processes_at_start": {"A": a["environment"].get("other_gpu_compute_processes_at_start"),
                                         "B": b["environment"].get("other_gpu_compute_processes_at_start")},
    }


# --------------------------------------------------------------- aggregate


def _pp(a, b):
    return None if a is None or b is None else (b - a) * 100


def aggregate(a: dict, b: dict) -> dict:
    ma, mb = a["computation"]["metrics"], b["computation"]["metrics"]
    rows = {}
    for k in map(str, K_VALUES):
        for name in ("sufficiency", "document_recall_macro", "document_recall_micro"):
            va, vb = ma["at_k"][k][name], mb["at_k"][k][name]
            rows[f"{name}@{k}"] = {"dense": va, "hybrid": vb, "delta_pp": _pp(va, vb)}
        qa, qb = ma["at_k"][k]["quote_hit"], mb["at_k"][k]["quote_hit"]
        rows[f"quote_hit@{k}"] = {"dense": qa["rate"], "hybrid": qb["rate"], "delta_pp": _pp(qa["rate"], qb["rate"]),
                                  "denominator": qa["denominator"], "role": "diagnostic"}
    rows["mrr"] = {"dense": ma["mrr"], "hybrid": mb["mrr"], "delta": mb["mrr"] - ma["mrr"],
                   "note": "MRR is a mean reciprocal rank; its delta is an absolute difference, not pp"}
    return {"evaluable_item_count": ma["evaluable_item_count"], "item_weight_pp": 100 / ma["evaluable_item_count"],
            "metrics": rows}


def latency_comparison(a: dict, b: dict, comparable: bool) -> dict:
    out = {"basis": "warm retrieval@k, nearest-rank percentiles (protocol §7.2)", "comparable": comparable,
           "retrieval": {}, "components": {"dense": a["latency"]["warm"], "hybrid": b["latency"]["warm"]}}
    for k in map(str, K_VALUES):
        sa, sb = a["latency"]["warm"]["retrieval"][k], b["latency"]["warm"]["retrieval"][k]
        row = {}
        for stat in ("p50_ms", "p95_ms", "mean_ms", "max_ms"):
            row[stat] = {"dense": sa[stat], "hybrid": sb[stat],
                         "delta_ms": sb[stat] - sa[stat] if comparable else None,
                         "delta_percent": (sb[stat] - sa[stat]) / sa[stat] * 100 if comparable else None}
        row["count"] = {"dense": sa["count"], "hybrid": sb["count"]}
        out["retrieval"][k] = row
    worst = {m: max(r["retrieval"][k]["p95_ms"] for k in map(str, K_VALUES))
             for m, r in (("dense", a["latency"]["warm"]), ("hybrid", b["latency"]["warm"]))}
    out["max_p95_ms"] = worst
    out["target_ms"] = LATENCY_TARGET_MS
    out["hybrid_acceptable"] = worst["hybrid"] <= LATENCY_TARGET_MS
    return out


# --------------------------------------------------------------- per query


def first_rank(ranking, documents):
    return next((r for r, d in enumerate(ranking, 1) if d in documents), None)


def first_sufficient_rank(item, ranking):
    """Protocol §8 diagnostic: smallest K' <= K_max whose top-K' is sufficient."""
    return next((k for k in range(1, len(ranking) + 1) if golden_tools.sufficient(item, ranking[:k])), None)


def dominance(a_vector, b_vector) -> str:
    better = any(y > x for x, y in zip(a_vector, b_vector))
    worse = any(y < x for x, y in zip(a_vector, b_vector))
    return {(False, False): "TIE", (True, False): "WIN", (False, True): "LOSS", (True, True): "MIXED"}[(better, worse)]


VECTOR = [f"sufficiency@{k}" for k in K_VALUES] + [f"recall_hits@{k}" for k in K_VALUES] \
    + ["reciprocal_rank"]


def item_vector(run: dict, item_id: str) -> list:
    at_k = run["computation"]["metrics"]["at_k"]
    rows = [at_k[str(k)]["per_item"][item_id] for k in K_VALUES]
    return [int(r["sufficiency"]) for r in rows] + [r["recall_hits"] for r in rows] + [rows[0]["reciprocal_rank"]]


def slices_of(item) -> list[str]:
    """Protocol §9.1: derived only from Golden fields."""
    groups = item["evidence_groups"]
    negatives = item.get("hard_negatives") or []
    tags = [f"question_type:{item['question_type']}"]
    if negatives:
        tags.append("HAS_HARD_NEGATIVE")
    if any(n["temporal_conflict"] for n in negatives):
        tags.append("TEMPORAL_CONFLICT_PRESENT")
    if item.get("partial_evidence_items"):
        tags.append("HAS_PARTIAL_EVIDENCE")
    if any(len({e["document_id"] for e in g["items"]}) > 1 for g in groups):
        tags.append("MULTI_DOCUMENT_GROUP")
    if len(groups) > 1:
        tags.append("MULTI_GROUP")
    tags += sorted({f"evidence_form:{e['evidence_form']}" for g in groups for e in g["items"]})
    return tags


def per_query(a: dict, b: dict, items: dict, corpus: dict) -> list[dict]:
    successors = {r["supersedes"] for r in corpus.values() if r.get("supersedes")}
    rows = []
    for item_id in a["computation"]["evaluation"]["evaluable_item_ids"]:
        item = items[item_id]
        relevant = metrics.relevant_documents(item)
        rank_a = [r["document_id"] for r in a["computation"]["rankings"][item_id]]
        rank_b = [r["document_id"] for r in b["computation"]["rankings"][item_id]]
        legs = b["computation"]["legs"][item_id]
        dense_leg = [r["document_id"] for r in legs["dense"]]
        sparse_leg = [r["document_id"] for r in legs["sparse"]]
        va, vb = item_vector(a, item_id), item_vector(b, item_id)
        topics = {corpus[d]["topic_slug"] for d in relevant}
        partial = {p["document_id"] for p in item.get("partial_evidence_items") or []}
        best_a, best_b = first_rank(rank_a, relevant), first_rank(rank_b, relevant)

        def placement(document):
            ra, rb = rank_a.index(document) + 1, rank_b.index(document) + 1
            return {"document_id": document, "rank_dense": ra, "rank_hybrid": rb,
                    "above_first_relevant_dense": ra < best_a, "above_first_relevant_hybrid": rb < best_b,
                    "in_top_k_dense": {str(k): ra <= k for k in K_VALUES},
                    "in_top_k_hybrid": {str(k): rb <= k for k in K_VALUES},
                    "rank_sparse_leg": sparse_leg.index(document) + 1 if document in sparse_leg else None}

        changed = [name for name, x, y in zip(VECTOR, va, vb) if x != y]
        rows.append({
            "item_id": item_id,
            "question_type": item["question_type"],
            "slices": slices_of(item),
            "evidence_groups": [sorted({e["document_id"] for e in g["items"]}) for g in item["evidence_groups"]],
            "sufficient_evidence_union": sorted(relevant),
            "partial_evidence": sorted(partial),
            "ranking_dense": rank_a,
            "ranking_hybrid": rank_b,
            "fused_scores": [r["score"] for r in b["computation"]["rankings"][item_id]],
            "dense_leg": legs["dense"],
            "sparse_leg": legs["sparse"],
            "sparse_leg_length": len(sparse_leg),
            "first_relevant_rank": {"dense": best_a, "hybrid": best_b,
                                    "dense_leg": first_rank(dense_leg, relevant),
                                    "sparse_leg": first_rank(sparse_leg, relevant)},
            "first_sufficient_rank": {"dense": first_sufficient_rank(item, rank_a),
                                      "hybrid": first_sufficient_rank(item, rank_b)},
            "vector_fields": VECTOR,
            "vector_dense": va,
            "vector_hybrid": vb,
            "changed_fields": changed,
            "outcome": dominance(va, vb),
            "sufficiency_regressed": any(y < x for x, y in zip(va[:3], vb[:3])),
            "hard_negatives": [dict(placement(n["document_id"]), temporal_conflict=n["temporal_conflict"])
                               for n in item.get("hard_negatives") or []],
            "same_topic_non_evidence": [dict(placement(d), superseded=d in successors,
                                             partial_evidence=d in partial)
                                        for d in sorted(corpus) if corpus[d]["topic_slug"] in topics
                                        and d not in relevant],
        })
    return rows


def _mean(values) -> float:
    """Arithmetic mean with a correctly rounded sum.

    The comparison is generated under the application runtime (Python 3.12) and
    recomputed exactly by `phase2_validate` under the evaluation runtime (Python
    3.10). Built-in `sum()` over floats is compensated from 3.12 on and plain
    left-to-right before, so the same inputs could differ in the last bit.
    `math.fsum` returns the correctly rounded sum on every supported version.
    """
    values = list(values)
    return math.fsum(values) / len(values)


def slice_summary(rows: list[dict]) -> dict:
    out = {}
    for tag in sorted({t for r in rows for t in r["slices"]}):
        members = [r for r in rows if tag in r["slices"]]
        counts = {o: sum(r["outcome"] == o for r in members) for o in ("WIN", "TIE", "LOSS", "MIXED")}
        means = {}
        for i, name in enumerate(VECTOR):
            if name.startswith("recall_hits"):
                continue
            means[name] = {"dense": _mean(r["vector_dense"][i] for r in members),
                           "hybrid": _mean(r["vector_hybrid"][i] for r in members)}
        out[tag] = {"n": len(members), "item_ids": [r["item_id"] for r in members],
                    "outcomes": counts, "means": means}
    return out


def regressions(rows: list[dict]) -> dict:
    """Protocol §9.3: distractors that moved up under B, reported regardless of aggregates."""
    moved = []
    for row in rows:
        for kind in ("hard_negatives", "same_topic_non_evidence"):
            for p in row[kind]:
                if p["rank_hybrid"] < p["rank_dense"]:
                    moved.append({"item_id": row["item_id"], "kind": kind, **p})
    return {
        "distractors_ranked_higher_in_hybrid": moved,
        "hard_negative_above_first_relevant": {
            m: sum(p[f"above_first_relevant_{m}"] for r in rows for p in r["hard_negatives"])
            for m in ("dense", "hybrid")},
        "superseded_above_first_relevant": {
            m: sum(p[f"above_first_relevant_{m}"] for r in rows for p in r["same_topic_non_evidence"]
                   if p["superseded"]) for m in ("dense", "hybrid")},
    }


# ---------------------------------------------------------------- decision


def compare_values(pairs) -> str:
    better = any(b > a for a, b in pairs)
    worse = any(b < a for a, b in pairs)
    return {(False, False): "TIE", (True, False): "IMPROVED", (False, True): "REGRESSED",
            (True, True): "MIXED"}[(better, worse)]


def decide(agg: dict, rows: list[dict], lat: dict) -> dict:
    """Protocol §10, applied mechanically."""
    m = agg["metrics"]
    primary = "PRIMARY_" + compare_values([(m[f"sufficiency@{k}"]["dense"], m[f"sufficiency@{k}"]["hybrid"])
                                           for k in K_VALUES])
    secondary = "SECONDARY_" + compare_values(
        [(m["mrr"]["dense"], m["mrr"]["hybrid"])]
        + [(m[f"document_recall_macro@{k}"]["dense"], m[f"document_recall_macro@{k}"]["hybrid"])
           for k in K_VALUES])
    regressed_items = [r["item_id"] for r in rows if r["sufficiency_regressed"]]
    acceptable = lat["hybrid_acceptable"] and lat["comparable"]
    if primary == "PRIMARY_IMPROVED":
        decision = "HYBRID SUPPORTED" if not regressed_items and acceptable else "INCONCLUSIVE"
        case = "A" if decision == "HYBRID SUPPORTED" else None
    elif primary == "PRIMARY_MIXED":
        decision, case = "INCONCLUSIVE", None
    elif primary == "PRIMARY_TIE":
        decision, case = ("INCONCLUSIVE", None) if secondary == "SECONDARY_IMPROVED" else ("DENSE PREFERRED", "B")
    else:
        decision, case = "DENSE PREFERRED", "C"
    return {"primary": primary, "secondary": secondary,
            "secondary_used": primary == "PRIMARY_TIE",
            "latency": "LATENCY_ACCEPTABLE" if acceptable else "LATENCY_NOT_ACCEPTABLE",
            "sufficiency_regressed_items": regressed_items,
            "decision": decision, "case": case,
            "scope": "Golden v1 / pilot-v0.1, before any reranker (protocol §10.3); not a final "
                     "Phase 2 pipeline decision"}


# -------------------------------------------------------------------- main


def compare(dense_path: Path, hybrid_path: Path, root: Path = integrity.ROOT) -> dict:
    """The sealed comparison of one A/B pair; deterministic for the same input bytes."""
    root = Path(root)
    a, ref_a = load(dense_path, root)
    b, ref_b = load(hybrid_path, root)
    fairness = check_same_conditions(a, b, ref_a)
    inputs = a["computation"]["inputs"]
    golden_path, corpus_path = root / inputs["golden"]["path"], root / inputs["corpus"]["path"]
    require(integrity.sha256_bytes(golden_path.read_bytes()) == inputs["golden"]["sha256"], "Golden changed")
    require(integrity.sha256_bytes(corpus_path.read_bytes()) == inputs["corpus"]["sha256"], "corpus changed")
    items = {i["id"]: i for i in golden_tools.load_items(golden_path)}
    corpus = {r["document_id"]: r for r in map(json.loads, corpus_path.read_text(encoding="utf-8").splitlines())}
    agg = aggregate(a, b)
    lat = latency_comparison(a, b, fairness["latency_comparable"])
    rows = per_query(a, b, items, corpus)
    ca = a["computation"]
    return integrity.seal_comparison({
        "schema_version": integrity.COMPARISON_SCHEMA,
        "kind": KIND,
        "run_class": a["run_class"],
        "protocol": ca["protocol"],
        "source_revision": a["provenance"]["source_revision"],
        "inputs": {"dense": ref_a, "hybrid": ref_b},
        "config_identity": {
            "benchmark_series_id": ca["benchmark_series_id"],
            "golden": ca["inputs"]["golden"], "corpus": ca["inputs"]["corpus"],
            "candidate_config_sha256": ca["candidate_guard"]["config_sha256"],
            "controls_sha256": integrity.digest(ca["controls"]),
            "dense_retrieval_sha256": integrity.digest(ca["retrieval"]),
            "hybrid_retrieval_sha256": integrity.digest(b["computation"]["retrieval"]),
            "k_values": ca["retrieval"]["k_values"], "k_max": ca["retrieval"]["k_max"],
        },
        "fairness": fairness,
        "hybrid_configuration": b["computation"]["retrieval"],
        "aggregate": agg,
        "latency": lat,
        "per_query": rows,
        "outcome_counts": {o: sum(r["outcome"] == o for r in rows) for o in ("WIN", "TIE", "LOSS", "MIXED")},
        "slices": slice_summary(rows),
        "regression_analysis": regressions(rows),
        "decision": decide(agg, rows, lat),
        "orchestration": {"implementation": "scripts.phase2_comparison:compare",
                          "path": "scripts/phase2_comparison.py",
                          "sha256": integrity.sha256_bytes(Path(__file__).read_bytes())},
    })


def verify_comparison(path: Path, root: Path = integrity.ROOT) -> dict:
    """P1-04: seal, then a full recomputation from the recorded inputs must match."""
    stored = integrity.verify_comparison_seal(Path(path).read_bytes(), str(path))
    inputs = stored["inputs"]
    recomputed = compare(integrity.resolve(inputs["dense"]["path"], root),
                         integrity.resolve(inputs["hybrid"]["path"], root), root)
    differing = sorted(k for k in set(stored) | set(recomputed) if stored.get(k) != recomputed.get(k))
    require(not differing, f"comparison does not recompute from its inputs: {differing}")
    return stored


def admit(result: dict, root: Path = integrity.ROOT, head: str | None = None) -> None:
    """Canonical admission, apart from integrity (`compare` / `verify_comparison`).

    A canonical comparison is written only at the revision its runs came from and
    only if no failed series quarantined that revision (protocol §11.4). A
    diagnostic comparison is not admitted and is not checked here.
    """
    if result["run_class"] != "CANONICAL":
        return
    revision = result["source_revision"]
    integrity.require_admissible(revision, result["config_identity"]["benchmark_series_id"], root)
    integrity.require_head(revision, root, head)


def output_destination(path: Path, result: dict, root: Path = integrity.ROOT) -> Path:
    resolved = Path(path).resolve()
    results = (Path(root) / "evaluation/results").resolve()
    if result["run_class"] == "CANONICAL":
        expected = results / f"p2-comparison-{result['source_revision'][:8]}.json"
        require(resolved == expected, f"a canonical comparison lives at {expected}")
    else:
        require(not resolved.is_relative_to(results),
                "a diagnostic comparison must not be written into evaluation/results/")
    return resolved


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--dense", type=Path)
    parser.add_argument("--hybrid", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--verify", type=Path, metavar="COMPARISON", help="verify an existing comparison")
    args = parser.parse_args(argv)
    try:
        if args.verify:
            stored = verify_comparison(args.verify)
            print(f"VALID: {args.verify} ({stored['run_class']}, {stored['decision']['decision']})")
            return 0
        if not (args.dense and args.hybrid and args.output):
            parser.error("--dense, --hybrid and --output are required without --verify")
        result = compare(args.dense, args.hybrid)
        admit(result)
        digest = integrity.write_new(output_destination(args.output, result),
                                     integrity.canonical_bytes(result), ".phase2-")
        d = result["decision"]
        print(f"{result['run_class']} comparison: {args.output} sha256={digest}")
        print(f"  {d['primary']} {d['secondary']} {d['latency']} -> {d['decision']}"
              f" outcomes={result['outcome_counts']}")
        return 0
    except (integrity.IntegrityError, FileExistsError, OSError, ValueError, KeyError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
