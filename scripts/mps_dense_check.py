"""Diagnostic: does another device reproduce the recorded CUDA DENSE run? (M12-0)

Runs the production Dense stack on `--device` over the evaluable Golden items and compares it
with the recorded canonical run `evaluation/results/p2-final-dense-kanana-c0-ff55b9e0.json`:
the full document ranking of every item, the representative chunk and score of every ranked
row, and the whole metrics block. It writes nothing and is NOT a benchmark run: it uses the
same production objects and frozen inputs as `scripts.phase2_final_runner`, but has no
manifest, no latency passes and none of that runner's reference-hardware gates (it exists
because those gates refuse any host except the ADR-001 §4.5 RTX 4090).

    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 \\
    DASK_PDFTOTEXT_PATH=$HOME/.local/opt/poppler-22.02.0/bin/pdftotext \\
    .venv/bin/python -m scripts.mps_dense_check --device mps

Exit 0 only if rankings, representative chunks and the metrics block all match.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

from scripts import phase2_final_integrity as integrity
from scripts import phase2_final_runner as final_runner
from scripts import phase2_runner as m44
from scripts import stage2_metrics as metrics

RECORDED = "evaluation/results/p2-final-dense-kanana-c0-ff55b9e0.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--device", choices=("cpu", "cuda", "mps"), required=True)
    parser.add_argument("--cache-dir", default=os.environ.get("DASK_EMBEDDING_CACHE_DIR"))
    args = parser.parse_args(argv)

    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext
    from dask.composition_root.bootstrap import bootstrap_index, load_corpus_package
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_document_registry, build_embedding, build_stack

    recorded = json.loads((m44.ROOT / RECORDED).read_text(encoding="utf-8"))["computation"]
    inputs = m44.load_inputs()
    items, _excluded = m44.partition(inputs["items"], set(inputs["corpus_document_ids"]))

    settings = Settings(
        app_name="dense-device-check", environment="benchmark", log_level="WARNING",
        retrieval_mode="DENSE", retrieval_candidate_depth=integrity.FROZEN_HYBRID["candidate_depth"],
        embedding_candidate_id=m44.CANDIDATE_ID, embedding_device=args.device,
        embedding_cache_dir=args.cache_dir, embedding_local_files_only=True,
        pdftotext_path=os.environ.get("DASK_PDFTOTEXT_PATH", "pdftotext"),
    )
    stack = build_stack(settings, embedding=build_embedding(settings))
    bootstrap_index(
        parser=stack.parser, embedding=stack.embedding, search_index=stack.search_index,
        documents=load_corpus_package(m44.ROOT / m44.CORPUS_MANIFEST),
        registry=build_document_registry(stack.search_index), sparse_index=stack.sparse_index,
    )
    chunk_check = m44.check_chunks(stack, inputs["c0_chunks"])
    print("chunks vs the frozen C0 payload:", chunk_check)

    no_context = ContextUsage(False, False, ContextUsageReason.NO_CONTEXT)
    ranked = {}
    for item in items:
        result = stack.retrieval.retrieve(QueryContext(item["query"], no_context), top_k=integrity.K_MAX)
        ranked[item["id"]] = final_runner._evidence_rows(result)
    rankings = {i: [row["document_id"] for row in rows] for i, rows in ranked.items()}

    same_ranking = sum(rankings[i] == [r["document_id"] for r in recorded["rankings"][i]] for i in rankings)
    rows = [(a, b) for i in ranked for a, b in zip(ranked[i], recorded["rankings"][i], strict=True)]
    same_chunk = sum(a["chunk_id"] == b["chunk_id"] for a, b in rows)
    max_diff = max(abs(a["score"] - b["score"]) for a, b in rows)
    scores = metrics.evaluate(items, rankings, parsed_texts=inputs["p0_texts"], k_values=integrity.K_VALUES)
    metrics_same = json.loads(json.dumps(m44.serialize_metrics(scores))) == recorded["metrics"]

    print(f"device={args.device} items={len(items)}")
    print(f"document ranking identical: {same_ranking}/{len(items)}")
    print(f"representative chunk identical: {same_chunk}/{len(rows)}; max |score difference| = {max_diff:.3e}")
    print(f"metrics block identical to the recorded run: {metrics_same} (MRR {recorded["metrics"]["mrr"]})")
    ok = same_ranking == len(items) and same_chunk == len(rows) and metrics_same and chunk_check[
        "matches_frozen_c0_payload"]
    print("MATCH" if ok else "DIFFERENT")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
