"""Derive the frozen Golden v1 sample using Benchmark Plan §6.1.

Quote verification is inherited from golden-v1-review.md's publication review
for the pinned Golden/corpus bytes; structural validation alone cannot prove it.
This helper does not parse sources or produce a benchmark run/result record.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

try:
    from scripts.golden_tools import inspect_dataset, load_items, nonempty
    from scripts.corpus_tools import CorpusError, load_manifest, validate
except ModuleNotFoundError:
    from golden_tools import inspect_dataset, load_items, nonempty
    from corpus_tools import CorpusError, load_manifest, validate


ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / "evaluation/datasets/golden-v1.jsonl"
CORPUS = ROOT / "evaluation/corpus/pilot-v0.1"
ARTIFACT = ROOT / "evaluation/datasets/stage1-golden-v1.json"
DIAGNOSTICS = ROOT / "evaluation/datasets/stage1-golden-v1.diagnostics.json"
# Publication identities recorded in evaluation/datasets/golden-v1-review.md.
GOLDEN_SHA256 = "99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32"
CORPUS_SHA256 = "43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4"


def coverage_pool(items, documents):
    """Derive tags/exclusions from already validated, source-reviewed inputs."""
    pool, exclusions = {}, {}
    for item in items:
        groups = item["evidence_groups"]
        if not groups:
            exclusions[item["id"]] = "unanswerable"
            continue
        evidence = [e for g in groups for e in g["items"]]
        quoted = [e for e in evidence if nonempty(e.get("quote"))]
        if not quoted:
            forms = ",".join(sorted({e["evidence_form"] for e in evidence}))
            exclusions[item["id"]] = f"no sufficient evidence quote ({forms})"
            continue
        tags = {"topic_slug:" + documents[e["document_id"]]["topic_slug"] for e in evidence}
        tags.update("evidence_form:" + e["evidence_form"] for e in quoted)
        if any(n["temporal_conflict"] for n in item.get("hard_negatives", [])):
            tags.add("TEMPORAL_CONFLICT_PRESENT")
        if any(len({e["document_id"] for e in g["items"]}) > 1 for g in groups):
            tags.add("MULTI_DOCUMENT_GROUP")
        if len(groups) > 1:
            tags.add("MULTI_GROUP")
        pool[item["id"]] = tags
    return pool, exclusions


def greedy_select(pool):
    """Return selection-order IDs and new-tag trace; no fixed sample size."""
    uncovered = set().union(*pool.values())
    remaining = dict(pool)
    selected, trace = [], []
    while uncovered:
        # Every uncovered tag remains in at least one unselected item's tags.
        identity = min(remaining, key=lambda key: (-len(remaining[key] & uncovered), key))
        gained = remaining.pop(identity) & uncovered
        selected.append(identity)
        trace.append({"item_id": identity, "new_tags": sorted(gained)})
        uncovered -= gained
    return selected, trace


def build_sample():
    for path, expected in ((GOLDEN, GOLDEN_SHA256), (CORPUS / "manifest.jsonl", CORPUS_SHA256)):
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"publication identity changed; source review required: {path}")
    errors = validate(CORPUS)
    if errors:
        raise ValueError("corpus validation failed: " + "; ".join(errors))
    items = load_items(GOLDEN)
    documents = {r["document_id"]: r for r in load_manifest(CORPUS)}
    report = inspect_dataset(items, documents, canonical=True)
    if not report["canonical_valid"]:
        raise ValueError("canonical Golden validation failed")
    pool, exclusions = coverage_pool(items, documents)
    if not pool:
        raise ValueError("no eligible item; Stage 1 sample cannot be frozen")
    selected, trace = greedy_select(pool)
    artifact = {
        "sample_id": "stage1-golden-v1",
        "sample_version": "v1",
        "source_golden_version": "golden-v1",
        "source_golden_sha256": GOLDEN_SHA256,
        "selection_protocol_reference": "docs/evaluation/retrieval-benchmark-plan.md#61-stage-1--cheap-screening",
        "selected_item_ids": selected,
        "selected_item_count": len(selected),
    }
    diagnostics = {"sample_id": artifact["sample_id"],
                   "sample_version": artifact["sample_version"],
                   "sample_sha256": hashlib.sha256(serialize(artifact)).hexdigest(),
                   "source_corpus_manifest_path": "evaluation/corpus/pilot-v0.1/manifest.jsonl",
                   "source_corpus_manifest_sha256": CORPUS_SHA256,
                   "eligible_item_ids": sorted(pool), "exclusions": exclusions,
                   "coverage_universe": sorted(set().union(*pool.values())),
                   "selection_trace": trace}
    return artifact, diagnostics


def serialize(artifact):
    return (json.dumps(artifact, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Verify the existing artifact without writing")
    args = parser.parse_args()
    try:
        artifact, diagnostics = build_sample()
        outputs = ((ARTIFACT, serialize(artifact)), (DIAGNOSTICS, serialize(diagnostics)))
        if args.check:
            for path, expected in outputs:
                if path.read_bytes() != expected:
                    raise ValueError(f"artifact does not match deterministic selection: {path}")
        else:
            for path, expected in outputs:
                path.write_bytes(expected)
        print(json.dumps(diagnostics, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, CorpusError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
