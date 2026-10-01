"""Phase 2 final comparison — DENSE vs HYBRID vs HYBRID_RERANK (M4-7).

Owner protocol: docs/evaluation/phase2-final-retrieval-benchmark-protocol.md.

Reads three `PHASE2_FINAL_METHOD_RUN` result artifacts and writes one comparison
artifact. It recomputes no retrieval and no metric: aggregates and per-item
values are read from each run, which computed them with the one Phase 1 metric
implementation. What this module adds is only what the protocol pre-registers on
top of them: pairwise deltas, the per-query WIN / TIE / LOSS / MIXED dominance
classification for each pair, slices, distractor and representative-passage
observations, and the mechanical decision (protocol §9).

The semantic helpers (first rank, dominance, slices, the IMPROVED / REGRESSED /
MIXED / TIE comparison) are the M4-4 ones, imported from
`scripts.phase2_comparison`, which stays unchanged: one definition. The bytes of
that module are recorded in the artifact, so a changed definition is a changed
comparison, never a silent one.

It refuses (fail closed) to compare runs that differ in anything but the method:
protocol, inputs, embedding, controls, K, partition, query text, source snapshot,
environment, or the hybrid stages DENSE-less pairs share. A canonical comparison
also requires the execution chain DENSE → HYBRID → HYBRID_RERANK, each run naming
its predecessor's exact bytes. Only a diagnostic comparison may record
`latency_comparable = false` and continue.

Standard library only (Python 3.10+):
    .venv/bin/python -m scripts.phase2_final_comparison --dense A.json --hybrid B.json \\
        --hybrid-rerank C.json --output D.json
    .venv/bin/python -m scripts.phase2_final_comparison --verify D.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from scripts import golden_tools
from scripts import phase2_comparison as m4
from scripts import phase2_final_integrity as integrity
from scripts import stage2_metrics as metrics

DENSE, HYBRID, HYBRID_RERANK = integrity.DENSE, integrity.HYBRID, integrity.HYBRID_RERANK
METHODS = integrity.METHODS
PAIRS = integrity.PAIRS
HYBRID_FAMILY = integrity.HYBRID_FAMILY
K_VALUES = integrity.K_VALUES
KEYS = {DENSE: "dense", HYBRID: "hybrid", HYBRID_RERANK: "hybrid_rerank"}
PAIR_KEYS = {pair: f"{KEYS[pair[0]]}_to_{KEYS[pair[1]]}" for pair in PAIRS}
# Fields that must be byte-equal for the three runs to be one comparison (protocol §4).
SHARED_COMPUTATION = m4.SHARED_COMPUTATION
SHARED_ENVIRONMENT = m4.SHARED_ENVIRONMENT
VECTOR = m4.VECTOR
OUTCOMES = ("WIN", "TIE", "LOSS", "MIXED")
REUSED = "scripts/phase2_comparison.py"


class ComparisonError(integrity.IntegrityError):
    pass


def require(condition, message):
    if not condition:
        raise ComparisonError(message)


def load(path: Path, root: Path) -> tuple[dict, dict]:
    """A method run is used only after its bytes, seals and frozen values verify."""
    data = Path(path).read_bytes()
    artifact = integrity.verify_run(data, str(path))
    return artifact, integrity.run_identity(integrity.path_label(path, root), data, artifact)


# ---------------------------------------------------------------- fairness


def _docs(rows):
    return [r["document_id"] for r in rows]


def check_execution_chain(runs: dict, identities: dict, canonical: bool) -> str:
    """Protocol §10: each run recorded the exact bytes of the run it follows."""
    first = runs[DENSE]["execution"]
    require(all(runs[m]["execution"]["series_id"] == first["series_id"]
                and runs[m]["execution"]["method_order"] == list(METHODS) for m in METHODS),
            "the runs belong to different execution series")
    require([runs[m]["execution"]["position"] for m in METHODS] == [1, 2, 3], "the runs are not in positions 1, 2, 3")
    require(first["predecessor"] is None, "DENSE is not the first run of the series")
    chain = "VERIFIED"
    for earlier, later in zip(METHODS, METHODS[1:]):
        recorded = runs[later]["execution"]["predecessor"]
        if recorded is None:
            require(not canonical, f"canonical {later} does not name its predecessor {earlier}")
            chain = "UNVERIFIED (diagnostic run without --after)"
            continue
        require(recorded == identities[earlier], f"{later}'s recorded predecessor is not this {earlier} result")
    return chain


def check_same_conditions(runs: dict, identities: dict) -> dict:
    for method in METHODS:
        require(runs[method]["method"] == method, f"the {method} slot holds a {runs[method]['method']} run")
    classes = {runs[m]["run_class"] for m in METHODS}
    require(len(classes) == 1, "canonical and diagnostic runs are not compared")
    canonical = classes == {"CANONICAL"}
    comps = {m: runs[m]["computation"] for m in METHODS}
    for field in SHARED_COMPUTATION:
        require(all(comps[m][field] == comps[DENSE][field] for m in METHODS),
                f"the runs differ beyond the method: {field}")
    for field in ("k_values", "k_max"):
        require(len({json.dumps(comps[m]["retrieval"][field]) for m in METHODS}) == 1, f"retrieval.{field} differs")
    require(comps[DENSE]["retrieval"]["k_values"] == list(K_VALUES), f"evaluation K is not {list(K_VALUES)}")
    stage = lambda m: [comps[m]["retrieval"][f] for f in ("candidate_depth", "sparse", "fusion")]  # noqa: E731
    require(stage(HYBRID) == stage(HYBRID_RERANK), "HYBRID and HYBRID_RERANK differ in candidate_depth/sparse/fusion")
    prov = {m: runs[m]["provenance"] for m in METHODS}
    require(all(prov[m]["source_revision"] == prov[DENSE]["source_revision"]
                and prov[m]["working_tree_dirty"] == prov[DENSE]["working_tree_dirty"]
                and prov[m]["source_snapshot"] == prov[DENSE]["source_snapshot"] for m in METHODS),
            "the runs ran from different source (protocol §4)")
    if canonical:
        require(not prov[DENSE]["working_tree_dirty"], "a canonical series must come from a clean tree")
    chain = check_execution_chain(runs, identities, canonical)
    # The dense leg of both hybrid pipelines is the DENSE control; the sparse leg and
    # the fused order are shared by HYBRID and the pre-rerank candidates of HYBRID_RERANK.
    dense_rank = {i: _docs(rows) for i, rows in comps[DENSE]["rankings"].items()}
    for method in HYBRID_FAMILY:
        leg = {i: _docs(row["dense"]) for i, row in comps[method]["legs"].items()}
        differing = sorted(i for i in dense_rank if dense_rank[i] != leg.get(i))
        require(not differing, f"{method}'s dense leg differs from the DENSE ranking for {differing}")
    sparse = lambda m: {i: _docs(row["sparse"]) for i, row in comps[m]["legs"].items()}  # noqa: E731
    require(sparse(HYBRID) == sparse(HYBRID_RERANK), "HYBRID and HYBRID_RERANK sparse legs differ")
    hybrid, trace = comps[HYBRID]["rankings"], comps[HYBRID_RERANK]["reranking"]["per_item"]
    for item, rows in trace.items():
        fused = [(r["document_id"], r["chunk_id"], r["fused_score"]) for r in rows][:integrity.K_MAX]
        final = [(r["document_id"], r["chunk_id"], r["score"]) for r in hybrid[item]]
        require(fused == final, f"{item}: the candidates HYBRID_RERANK reranked are not HYBRID's fused ranking")
    env = {m: runs[m]["environment"] for m in METHODS}
    env_diff = [f for f in SHARED_ENVIRONMENT if any(env[m].get(f) != env[DENSE].get(f) for m in METHODS)]
    guards = {m: runs[m]["environment_guard"]["passed"] for m in METHODS}
    profiles_equal = all(runs[m]["environment_guard"]["reference_profile"]
                         == runs[DENSE]["environment_guard"]["reference_profile"] for m in METHODS)
    if canonical:
        require(not env_diff, f"canonical runs ran in different environments: {env_diff}")
        require(all(guards.values()) and profiles_equal,
                f"canonical runs must all pass the reference-environment and GPU guard: {guards}")
    return {
        "shared_computation_fields": list(SHARED_COMPUTATION),
        "source_revision": prov[DENSE]["source_revision"],
        "working_tree_dirty": prov[DENSE]["working_tree_dirty"],
        "hybrid_stages_equal": True,
        "dense_legs_equal_dense_ranking": True,
        "rerank_candidates_equal_hybrid_ranking": True,
        "execution_chain": chain,
        "environment_guard_passed": guards,
        "environment_differences": env_diff,
        "latency_comparable": not env_diff and all(guards.values()) and profiles_equal,
        "other_gpu_processes_at_start": {m: runs[m]["environment"].get("other_gpu_compute_processes_at_start")
                                         for m in METHODS},
    }


# --------------------------------------------------------------- aggregate


def _pp(a, b):
    return None if a is None or b is None else (b - a) * 100


def aggregate(runs: dict) -> dict:
    m = {method: runs[method]["computation"]["metrics"] for method in METHODS}
    rows = {}
    for k in map(str, K_VALUES):
        for name in ("sufficiency", "document_recall_macro", "document_recall_micro"):
            rows[f"{name}@{k}"] = {KEYS[x]: m[x]["at_k"][k][name] for x in METHODS}
        rows[f"quote_hit@{k}"] = {KEYS[x]: m[x]["at_k"][k]["quote_hit"]["rate"] for x in METHODS}
        rows[f"quote_hit@{k}"]["denominator"] = m[DENSE]["at_k"][k]["quote_hit"]["denominator"]
        rows[f"quote_hit@{k}"]["role"] = "diagnostic"
    rows["mrr"] = {KEYS[x]: m[x]["mrr"] for x in METHODS}
    rows["mrr"]["note"] = "MRR is a mean reciprocal rank; its delta is an absolute difference, not pp"
    pairwise = {}
    for pair in PAIRS:
        a, b = KEYS[pair[0]], KEYS[pair[1]]
        deltas = {}
        for name, row in rows.items():
            if name == "mrr":
                deltas[name] = row[b] - row[a]
            else:
                deltas[name] = _pp(row[a], row[b])
        pairwise[PAIR_KEYS[pair]] = {"from": pair[0], "to": pair[1], "delta": deltas,
                                     "delta_unit": "percentage points (mrr: absolute)"}
    count = m[DENSE]["evaluable_item_count"]
    return {"evaluable_item_count": count, "item_weight_pp": 100 / count, "metrics": rows, "pairwise": pairwise}


def latency_comparison(runs: dict, comparable: bool) -> dict:
    warm = {m: runs[m]["latency"]["warm"] for m in METHODS}
    out = {"basis": "warm retrieval@k, nearest-rank percentiles (protocol §8)", "comparable": comparable,
           "retrieval": {}, "components": {KEYS[m]: warm[m] for m in METHODS}}
    for k in map(str, K_VALUES):
        row = {}
        for stat in ("p50_ms", "p95_ms", "mean_ms", "max_ms"):
            row[stat] = {KEYS[m]: warm[m]["retrieval"][k][stat] for m in METHODS}
            row[stat]["delta"] = {
                PAIR_KEYS[pair]: {
                    "delta_ms": warm[pair[1]]["retrieval"][k][stat] - warm[pair[0]]["retrieval"][k][stat]
                    if comparable else None,
                    "delta_percent": (warm[pair[1]]["retrieval"][k][stat] - warm[pair[0]]["retrieval"][k][stat])
                    / warm[pair[0]]["retrieval"][k][stat] * 100 if comparable else None}
                for pair in PAIRS}
        row["count"] = {KEYS[m]: warm[m]["retrieval"][k]["count"] for m in METHODS}
        out["retrieval"][k] = row
    worst = {KEYS[m]: max(warm[m]["retrieval"][k]["p95_ms"] for k in map(str, K_VALUES)) for m in METHODS}
    out["max_p95_ms"] = worst
    out["target_ms"] = integrity.LATENCY_TARGET_MS
    out["acceptable"] = {key: bool(comparable and worst[key] <= integrity.LATENCY_TARGET_MS) for key in worst}
    # Single observations, never pooled with warm samples and never used by the decision (protocol §8.5).
    out["cold_diagnostics_ns"] = {KEYS[m]: runs[m]["latency"]["cold_ns"] for m in METHODS}
    return out


# --------------------------------------------------------------- per query


def per_query(runs: dict, items: dict, corpus: dict) -> list[dict]:
    successors = {r["supersedes"] for r in corpus.values() if r.get("supersedes")}
    comps = {m: runs[m]["computation"] for m in METHODS}
    rows = []
    for item_id in comps[DENSE]["evaluation"]["evaluable_item_ids"]:
        item = items[item_id]
        relevant = metrics.relevant_documents(item)
        rank = {m: _docs(comps[m]["rankings"][item_id]) for m in METHODS}
        legs = comps[HYBRID]["legs"][item_id]
        dense_leg, sparse_leg = _docs(legs["dense"]), _docs(legs["sparse"])
        vectors = {m: m4.item_vector(runs[m], item_id) for m in METHODS}
        topics = {corpus[d]["topic_slug"] for d in relevant}
        partial = {p["document_id"] for p in item.get("partial_evidence_items") or []}
        best = {m: m4.first_rank(rank[m], relevant) for m in METHODS}

        def placement(document):
            ranks = {KEYS[m]: rank[m].index(document) + 1 for m in METHODS}
            return {"document_id": document, "rank": ranks,
                    "above_first_relevant": {KEYS[m]: ranks[KEYS[m]] < best[m] for m in METHODS},
                    "in_top_k": {KEYS[m]: {str(k): ranks[KEYS[m]] <= k for k in K_VALUES} for m in METHODS},
                    "rank_sparse_leg": sparse_leg.index(document) + 1 if document in sparse_leg else None}

        pairwise = {}
        for pair in PAIRS:
            va, vb = vectors[pair[0]], vectors[pair[1]]
            pairwise[PAIR_KEYS[pair]] = {
                "outcome": m4.dominance(va, vb),
                "changed_fields": [name for name, x, y in zip(VECTOR, va, vb) if x != y],
                "sufficiency_regressed": any(y < x for x, y in zip(va[:3], vb[:3]))}
        trace = comps[HYBRID_RERANK]["reranking"]["per_item"][item_id]
        rows.append({
            "item_id": item_id,
            "question_type": item["question_type"],
            "slices": m4.slices_of(item),
            "evidence_groups": [sorted({e["document_id"] for e in g["items"]}) for g in item["evidence_groups"]],
            "sufficient_evidence_union": sorted(relevant),
            "partial_evidence": sorted(partial),
            "ranking": {KEYS[m]: rank[m] for m in METHODS},
            "final_scores": {KEYS[m]: [r["score"] for r in comps[m]["rankings"][item_id]] for m in METHODS},
            "dense_leg": legs["dense"],
            "sparse_leg": legs["sparse"],
            "sparse_leg_length": len(sparse_leg),
            "rerank": [{k: r[k] for k in ("document_id", "fused_rank", "fused_score", "rerank_rank",
                                          "rerank_score", "passage_sha256")} for r in trace],
            "first_relevant_rank": {**{KEYS[m]: best[m] for m in METHODS},
                                    "dense_leg": m4.first_rank(dense_leg, relevant),
                                    "sparse_leg": m4.first_rank(sparse_leg, relevant)},
            "first_sufficient_rank": {KEYS[m]: m4.first_sufficient_rank(item, rank[m]) for m in METHODS},
            "vector_fields": VECTOR,
            "vector": {KEYS[m]: vectors[m] for m in METHODS},
            "pairwise": pairwise,
            "hard_negatives": [dict(placement(n["document_id"]), temporal_conflict=n["temporal_conflict"])
                               for n in item.get("hard_negatives") or []],
            "same_topic_non_evidence": [dict(placement(d), superseded=d in successors,
                                             partial_evidence=d in partial)
                                        for d in sorted(corpus) if corpus[d]["topic_slug"] in topics
                                        and d not in relevant],
        })
    return rows


def slice_summary(rows: list[dict]) -> dict:
    out = {}
    for tag in sorted({t for r in rows for t in r["slices"]}):
        members = [r for r in rows if tag in r["slices"]]
        outcomes = {PAIR_KEYS[pair]: {o: sum(r["pairwise"][PAIR_KEYS[pair]]["outcome"] == o for r in members)
                                      for o in OUTCOMES} for pair in PAIRS}
        means = {}
        for i, name in enumerate(VECTOR):
            if name.startswith("recall_hits"):
                continue
            means[name] = {KEYS[m]: m4._mean(r["vector"][KEYS[m]][i] for r in members) for m in METHODS}
        out[tag] = {"n": len(members), "item_ids": [r["item_id"] for r in members],
                    "outcomes": outcomes, "means": means}
    return out


def regressions(rows: list[dict]) -> dict:
    """Protocol §6.3: distractors that moved up in the later pipeline of a pair, regardless of aggregates."""
    out = {"hard_negative_above_first_relevant": {
        KEYS[m]: sum(p["above_first_relevant"][KEYS[m]] for r in rows for p in r["hard_negatives"])
        for m in METHODS},
        "superseded_above_first_relevant": {
            KEYS[m]: sum(p["above_first_relevant"][KEYS[m]] for r in rows for p in r["same_topic_non_evidence"]
                         if p["superseded"]) for m in METHODS},
        "distractors_ranked_higher": {}}
    for pair in PAIRS:
        a, b = KEYS[pair[0]], KEYS[pair[1]]
        out["distractors_ranked_higher"][PAIR_KEYS[pair]] = [
            {"item_id": r["item_id"], "kind": kind, **p}
            for r in rows for kind in ("hard_negatives", "same_topic_non_evidence")
            for p in r[kind] if p["rank"][b] < p["rank"][a]]
    return out


def structural_limitations(runs: dict, rows: list[dict]) -> dict:
    """Protocol §7: representative passages that are byte-identical across documents.

    The reranker input is the query and the representative passage only. Where two
    documents' passages are identical, no reranker can tell them apart, and an
    exact score tie falls back to the fused order. Derived from the recorded
    passage hashes only; no outcome is used to label an item.
    """
    trace = runs[HYBRID_RERANK]["computation"]["reranking"]["per_item"]
    items = []
    for row in rows:
        by_hash = {}
        for r in trace[row["item_id"]]:
            by_hash.setdefault(r["passage_sha256"], []).append(r["document_id"])
        groups = []
        for documents in by_hash.values():
            if len(documents) > 1:
                evidence = set(documents) & set(row["sufficient_evidence_union"])
                groups.append({"document_ids": sorted(documents),
                               "contains_sufficient_evidence_document": bool(evidence),
                               "contains_non_evidence_document": bool(set(documents) - evidence)})
        if groups:
            items.append({"item_id": row["item_id"], "identical_passage_groups": sorted(
                groups, key=lambda g: g["document_ids"]),
                "evidence_indistinguishable_from_non_evidence": any(
                    g["contains_sufficient_evidence_document"] and g["contains_non_evidence_document"]
                    for g in groups)})
    return {"basis": "representative passage SHA-256 in the HYBRID_RERANK trace",
            "items": items,
            "item_ids_with_indistinguishable_evidence": [i["item_id"] for i in items
                                                         if i["evidence_indistinguishable_from_non_evidence"]]}


# ---------------------------------------------------------------- decision


def pair_verdict(pair: tuple, agg: dict, rows: list[dict], lat: dict) -> dict:
    """Protocol §9.1: the M4-4 §10.3 table applied to (simple, complex) = (earlier, later)."""
    simple, complex_ = KEYS[pair[0]], KEYS[pair[1]]
    metric = agg["metrics"]
    primary = "PRIMARY_" + m4.compare_values([(metric[f"sufficiency@{k}"][simple], metric[f"sufficiency@{k}"][complex_])
                                              for k in K_VALUES])
    secondary = "SECONDARY_" + m4.compare_values(
        [(metric["mrr"][simple], metric["mrr"][complex_])]
        + [(metric[f"document_recall_macro@{k}"][simple], metric[f"document_recall_macro@{k}"][complex_])
           for k in K_VALUES])
    key = PAIR_KEYS[pair]
    regressed = [r["item_id"] for r in rows if r["pairwise"][key]["sufficiency_regressed"]]
    acceptable = lat["acceptable"][complex_]
    if primary == "PRIMARY_IMPROVED":
        verdict = "COMPLEX_SUPPORTED" if not regressed and acceptable else "INCONCLUSIVE"
    elif primary == "PRIMARY_MIXED":
        verdict = "INCONCLUSIVE"
    elif primary == "PRIMARY_TIE":
        verdict = "INCONCLUSIVE" if secondary == "SECONDARY_IMPROVED" else "SIMPLE_PREFERRED"
    else:
        verdict = "SIMPLE_PREFERRED"
    winner = {"COMPLEX_SUPPORTED": pair[1], "SIMPLE_PREFERRED": pair[0], "INCONCLUSIVE": None}[verdict]
    return {"simple": pair[0], "complex": pair[1], "primary": primary, "secondary": secondary,
            "secondary_used": primary == "PRIMARY_TIE",
            "latency_of_complex": "LATENCY_ACCEPTABLE" if acceptable else "LATENCY_NOT_ACCEPTABLE",
            "sufficiency_regressed_items": regressed, "verdict": verdict, "beats": winner}


def synthesize(verdicts) -> str | None:
    """Protocol §9.2: the method that beat both of the others, else None.

    Only a pair verdict with a winner counts; `INCONCLUSIVE` and a tie give neither side a
    win. A cycle (A beats B, B beats C, C beats A) and a method that wins one pair and
    ties the other therefore both end with no method that beat every other.
    """
    beats = {(v["beats"], v["simple"] if v["beats"] == v["complex"] else v["complex"])
             for v in verdicts if v["beats"] is not None}
    best = [m for m in METHODS if all((m, other) in beats for other in METHODS if other != m)]
    return best[0] if best else None


def decide(agg: dict, rows: list[dict], lat: dict) -> dict:
    """Protocol §9, applied mechanically. A method is the best measured one iff it beat both others."""
    verdicts = {PAIR_KEYS[pair]: pair_verdict(pair, agg, rows, lat) for pair in PAIRS}
    best = synthesize(verdicts.values())
    decision = f"{best}_BEST_MEASURED" if best else "INCONCLUSIVE"
    return {
        "pairwise": verdicts,
        "best_measured_method": best,
        "decision": decision,
        "scope": "Golden v1 / pilot-v0.1. A measurement conclusion under protocol "
                 f"{integrity.PROTOCOL} {integrity.PROTOCOL_VERSION} only. It does not adopt a production "
                 "retrieval method or change a default: that decision is owned by M4-8.",
        "statistical_note": f"{agg['evaluable_item_count']} evaluable items; one item is "
                            f"{agg['item_weight_pp']:.2f} percentage points. No significance test was run and "
                            "no statistical significance is claimed.",
    }


# -------------------------------------------------------------------- main


def compare(paths: dict, root: Path = integrity.ROOT) -> dict:
    """The sealed comparison of one DENSE / HYBRID / HYBRID_RERANK triple; deterministic for the same bytes."""
    root = Path(root)
    require(set(paths) == set(METHODS), f"exactly one run per method is required: {list(METHODS)}")
    loaded = {m: load(paths[m], root) for m in METHODS}
    runs = {m: loaded[m][0] for m in METHODS}
    identities = {m: loaded[m][1] for m in METHODS}
    require(len({i["path"] for i in identities.values()}) == 3 and len({i["sha256"] for i in identities.values()}) == 3,
            "the three runs must be three distinct result files")
    fairness = check_same_conditions(runs, identities)
    c = runs[DENSE]["computation"]
    inputs = c["inputs"]
    golden_path, corpus_path = root / inputs["golden"]["path"], root / inputs["corpus"]["path"]
    require(integrity.sha256_bytes(golden_path.read_bytes()) == inputs["golden"]["sha256"], "Golden changed")
    require(integrity.sha256_bytes(corpus_path.read_bytes()) == inputs["corpus"]["sha256"], "corpus changed")
    items = {i["id"]: i for i in golden_tools.load_items(golden_path)}
    corpus = {r["document_id"]: r for r in map(json.loads, corpus_path.read_text(encoding="utf-8").splitlines())}
    agg = aggregate(runs)
    lat = latency_comparison(runs, fairness["latency_comparable"])
    rows = per_query(runs, items, corpus)
    config = runs[HYBRID]["computation"]["retrieval"]
    return integrity.seal_comparison({
        "schema_version": integrity.COMPARISON_SCHEMA,
        "kind": integrity.COMPARISON_KIND,
        "run_class": runs[DENSE]["run_class"],
        "protocol": c["protocol"],
        "source_revision": runs[DENSE]["provenance"]["source_revision"],
        "inputs": {KEYS[m]: identities[m] for m in METHODS},
        "config_identity": {
            "benchmark_series_id": c["benchmark_series_id"],
            "golden": inputs["golden"], "corpus": inputs["corpus"],
            "candidate_config_sha256": c["candidate_guard"]["config_sha256"],
            "controls_sha256": integrity.digest(c["controls"]),
            "retrieval_sha256": {KEYS[m]: integrity.digest(runs[m]["computation"]["retrieval"]) for m in METHODS},
            "hybrid_stages_sha256": integrity.digest([config[f] for f in ("candidate_depth", "sparse", "fusion")]),
            "reranker_sha256": integrity.digest(runs[HYBRID_RERANK]["computation"]["retrieval"]["reranker"]),
            "k_values": c["retrieval"]["k_values"], "k_max": c["retrieval"]["k_max"],
        },
        "fairness": fairness,
        "aggregate": agg,
        "latency": lat,
        "per_query": rows,
        "outcome_counts": {PAIR_KEYS[pair]: {o: sum(r["pairwise"][PAIR_KEYS[pair]]["outcome"] == o for r in rows)
                                             for o in OUTCOMES} for pair in PAIRS},
        "slices": slice_summary(rows),
        "regression_analysis": regressions(rows),
        "structural_limitations": structural_limitations(runs, rows),
        "decision": decide(agg, rows, lat),
        "orchestration": {"implementation": "scripts.phase2_final_comparison:compare",
                          "path": "scripts/phase2_final_comparison.py",
                          "sha256": integrity.sha256_bytes(Path(__file__).read_bytes()),
                          "reuses": {"path": REUSED,
                                     "sha256": integrity.sha256_bytes(Path(m4.__file__).read_bytes())}},
    })


def verify_comparison(path: Path, root: Path = integrity.ROOT) -> dict:
    """Seal, then a full recomputation from the recorded inputs must match byte for byte."""
    stored = verify_comparison_seal(Path(path).read_bytes(), str(path))
    inputs = stored["inputs"]
    require(set(inputs) == set(KEYS.values()), f"comparison inputs must be exactly {sorted(KEYS.values())}")
    recomputed = compare({m: integrity.resolve(inputs[KEYS[m]]["path"], root) for m in METHODS}, root)
    differing = sorted(k for k in set(stored) | set(recomputed) if stored.get(k) != recomputed.get(k))
    require(not differing, f"comparison does not recompute from its inputs: {differing}")
    return stored


def verify_comparison_seal(data: bytes, label: str = "comparison") -> dict:
    artifact = integrity.parse(data, label)
    integrity.require(artifact.get("schema_version") == integrity.COMPARISON_SCHEMA,
                      f"{label}: schema_version is not {integrity.COMPARISON_SCHEMA}")
    integrity.require(artifact.get("kind") == integrity.COMPARISON_KIND,
                      f"{label}: not a {integrity.COMPARISON_KIND}")
    body = {k: v for k, v in artifact.items() if k != "comparison_sha256"}
    integrity.require(artifact.get("comparison_sha256") == integrity.digest(body),
                      f"{label}: comparison_sha256 does not match the artifact")
    return artifact


def admit(result: dict, root: Path = integrity.ROOT, head: str | None = None) -> None:
    """Canonical admission, apart from integrity (`compare` / `verify_comparison`).

    A canonical comparison is written only at the revision its runs came from, only
    under a FROZEN protocol and only if no failed final series quarantined that
    revision (protocol §12). A diagnostic comparison is not admitted.
    """
    if result["run_class"] != "CANONICAL":
        return
    revision = result["source_revision"]
    integrity.require_admissible(revision, result["config_identity"]["benchmark_series_id"], root)
    integrity.require_frozen_protocol(root)
    integrity.require_head(revision, root, head)


def output_destination(path: Path, result: dict, root: Path = integrity.ROOT) -> Path:
    resolved = Path(path).resolve()
    results = (Path(root) / "evaluation/results").resolve()
    if result["run_class"] == "CANONICAL":
        expected = results / integrity.comparison_name(result["source_revision"])
        require(resolved == expected, f"a canonical comparison lives at {expected}")
    else:
        require(not resolved.is_relative_to(results),
                "a diagnostic comparison must not be written into evaluation/results/")
    return resolved


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--dense", type=Path)
    parser.add_argument("--hybrid", type=Path)
    parser.add_argument("--hybrid-rerank", type=Path, dest="hybrid_rerank")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--verify", type=Path, metavar="COMPARISON", help="verify an existing comparison")
    args = parser.parse_args(argv)
    try:
        if args.verify:
            stored = verify_comparison(args.verify)
            print(f"VALID: {args.verify} ({stored['run_class']}, {stored['decision']['decision']})")
            return 0
        if not (args.dense and args.hybrid and args.hybrid_rerank and args.output):
            parser.error("--dense, --hybrid, --hybrid-rerank and --output are required without --verify")
        result = compare({DENSE: args.dense, HYBRID: args.hybrid, HYBRID_RERANK: args.hybrid_rerank})
        admit(result)
        digest = integrity.write_new(output_destination(args.output, result),
                                     integrity.canonical_bytes(result), ".phase2-final-")
        decision = result["decision"]
        print(f"{result['run_class']} comparison: {args.output} sha256={digest}")
        print(f"  {decision['decision']} " + " ".join(f"{k}={v['verdict']}" for k, v in decision["pairwise"].items()))
        return 0
    except (integrity.IntegrityError, FileExistsError, OSError, ValueError, KeyError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
