"""Minimal Stage 2 orchestration; Benchmark Plan §6.2.

Wiring only. Every component it drives already exists and is frozen: the C0
common chunks, the Stage 1 candidate configs and EmbeddingAdapter, S0 exact
search and the Stage 2 metric module. This module defines no parser, chunking,
search, ranking or metric behaviour of its own, and runs exactly one candidate
per process so the three runs differ in embedding configuration alone.

The published artifact is this runner's own reproducibility record, not the
canonical Stage 2 result contract; Run Manifest Spec §10 still declares that
field-level schema an Open Question.

Run: python -m scripts.stage2_runner --candidate bge-m3 --result-path ...
"""
import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
from types import MappingProxyType

from scripts import c0_chunker as c0
from scripts import c0_tokenizer_preflight as preflight
from scripts import stage1_runner
from scripts import stage1_sample as sample
from scripts import stage2_metrics as metrics
from scripts.golden_tools import load_items
from scripts.s0_search import CONFIG as S0_CONFIG, search
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import EmbeddingAdapter, EmbeddingHealthError, RuntimeUnavailable
from scripts.stage1_results import read_result

ROOT = c0.ROOT
GOLDEN = ROOT / "evaluation/datasets/golden-v1.jsonl"
CORPUS = ROOT / "evaluation/corpus/pilot-v0.1"
S0_IMPLEMENTATION = "scripts.s0_search:search"
METRICS_IMPLEMENTATION = "scripts.stage2_metrics:evaluate"

# Derived every run and compared; never substituted for the derivation itself.
FROZEN_BASELINE = MappingProxyType(dict(
    evaluable_item_count=12,
    unanswerable_item_ids=("gd-010", "gd-011", "gd-014"),
    no_eligible_evidence_group_item_ids=(),
    chunk_count=159,
    document_count=7,
))

# §8.2 Run Manifest exclusion enum; this runner only ever derives these two.
UNANSWERABLE = "UNANSWERABLE"
NO_ELIGIBLE_EVIDENCE_GROUP = "NO_ELIGIBLE_EVIDENCE_GROUP"


class Stage2Error(ValueError):
    """Input, invariant or orchestration failure; never a candidate judgment."""


def require(condition, message):
    if not condition:
        raise Stage2Error(message)


@dataclass(frozen=True)
class Stage2Inputs:
    items: tuple            # evaluable Golden items, item_id ascending
    excluded: tuple         # §8.2 exclusion records, item_id ascending
    chunks: tuple           # canonical C0 order, eligible documents only
    document_ids: tuple     # benchmark-eligible document domain, sorted
    document_eligibility: tuple
    texts: MappingProxyType
    identities: MappingProxyType


def _eligibility(report):
    """§4.1: eligibility is the frozen P0's parse outcome, nothing else."""
    rows = []
    for document in sorted(report["documents"], key=lambda d: d["document_id"]):
        status = document["parse_status"]
        eligible = status == "SUCCESS"
        rows.append(dict(document_id=document["document_id"], eligible=eligible,
                         reason_code=None if eligible else "PARSE_FAILED",
                         detail=None if eligible else f"P0 parse_status={status}"))
    return rows


def _partition(items, eligible):
    """§4.3 Evaluable(item, run); derived, then checked against the baseline."""
    evaluable, excluded = [], []
    for item in sorted(items, key=lambda i: i["id"]):
        groups = item["evidence_groups"]
        if not groups:
            excluded.append(dict(item_id=item["id"], reason_code=UNANSWERABLE,
                                 blocking_document_ids=[], detail=None))
            continue
        blocking = sorted({e["document_id"] for g in groups for e in g["items"]} - eligible)
        if any({e["document_id"] for e in g["items"]} <= eligible for g in groups):
            evaluable.append(item)
        else:
            excluded.append(dict(item_id=item["id"],
                                 reason_code=NO_ELIGIBLE_EVIDENCE_GROUP,
                                 blocking_document_ids=blocking, detail=None))
    return evaluable, excluded


def _check_baseline(evaluable, excluded, chunks, document_ids):
    """Refuse to run if the derived partition drifted from the frozen baseline."""
    def ids(reason):
        return tuple(e["item_id"] for e in excluded if e["reason_code"] == reason)
    derived = dict(evaluable_item_count=len(evaluable),
                   unanswerable_item_ids=ids(UNANSWERABLE),
                   no_eligible_evidence_group_item_ids=ids(NO_ELIGIBLE_EVIDENCE_GROUP),
                   chunk_count=len(chunks), document_count=len(document_ids))
    for key, expected in FROZEN_BASELINE.items():
        require(derived[key] == expected,
                f"derived {key}={derived[key]!r} differs from frozen baseline {expected!r}")


def indexed_chunks(chunks, eligible):
    """§3.1.1: only benchmark-eligible documents are indexed, order preserved."""
    return tuple(chunk for chunk in chunks if chunk["document_id"] in eligible)


def load_inputs():
    """Load and verify every frozen Stage 2 input; candidate-independent."""
    # load_chunks() re-derives C0 from P0 and refuses any drift from the frozen
    # C0 revision, so the 159 chunks here are the preflighted ones by construction.
    chunks, chunk_report = preflight.load_chunks()
    parse_report, texts = c0.load_inputs()

    golden_bytes = GOLDEN.read_bytes()
    corpus_manifest = CORPUS / "manifest.jsonl"
    golden_sha = c0.sha(golden_bytes)
    corpus_sha = c0.sha(corpus_manifest.read_bytes())
    # Reuse the identities already frozen for Stage 1 rather than restating them.
    require(golden_sha == sample.GOLDEN_SHA256, "Golden identity differs from the frozen dataset")
    require(corpus_sha == sample.CORPUS_SHA256, "corpus identity differs from the frozen manifest")

    report = json.loads((ROOT / preflight.REPORT).read_bytes())
    preflight.validate_report_identity(report)
    require(report["verdict"] == "PASS", "tokenizer preflight is not PASS")
    shared = c0.sha(c0.canonical_bytes(preflight.raw_identity(chunks)))
    require(shared == report["shared_input"]["checked_input_sha256"],
            "C0 shared-input identity differs from the tokenizer preflight evidence")

    eligibility = _eligibility(parse_report)
    eligible = {row["document_id"] for row in eligibility if row["eligible"]}
    evaluable, excluded = _partition(load_items(GOLDEN), eligible)
    indexed = indexed_chunks(chunks, eligible)
    _check_baseline(evaluable, excluded, indexed, eligible)

    return Stage2Inputs(
        items=tuple(evaluable), excluded=tuple(excluded), chunks=indexed,
        document_ids=tuple(sorted(eligible)), document_eligibility=tuple(eligibility),
        texts=MappingProxyType({d: texts[d] for d in sorted(eligible)}),
        identities=MappingProxyType(dict(
            golden=dict(path=GOLDEN.relative_to(ROOT).as_posix(), sha256=golden_sha),
            corpus=dict(path=corpus_manifest.relative_to(ROOT).as_posix(), sha256=corpus_sha),
            parse_report=preflight.identity(ROOT / "evaluation/parsed/pilot-v0.1/parse-report.json"),
            chunk_report=preflight.identity(c0.OUTPUT / "chunk-report.json"),
            chunk_payload=preflight.identity(c0.OUTPUT / "chunks/common.json"),
            tokenizer_preflight=preflight.identity(ROOT / preflight.REPORT),
            shared_input_sha256=shared,
            p0_control=parse_report["control"],
            c0_control=chunk_report["control"],
        )))


def stage1_evidence(candidate):
    """§10: refuse a candidate without frozen Stage 1 PASS evidence."""
    path = ROOT / "evaluation/results" / preflight.STAGE1[candidate.candidate_id]
    result = read_result(path)
    require(result["status"] == "PASS" and result["candidate"] == dict(
        model_id=candidate.model, revision=candidate.revision,
        config_sha256=candidate.identity()), "candidate lacks matching Stage 1 PASS evidence")
    return preflight.identity(path)


def embed(adapter, inputs):
    """Frozen query/document preprocessing; canonical C0 order, no truncation."""
    import numpy as np

    candidate = adapter.candidate
    candidate.validate()

    def one(method, text, label):
        try:
            vector = np.asarray(method(text), dtype=np.float64)
        except EmbeddingHealthError as exc:
            # Surface the offending input instead of a bare health failure.
            raise Stage2Error(f"{label}: {exc}") from exc
        require(vector.shape == (candidate.dimension,), f"{label}: unexpected dimension")
        require(bool(np.isfinite(vector).all()), f"{label}: non-finite embedding")
        require(float(np.linalg.norm(vector)) > 0, f"{label}: zero-norm embedding")
        return vector

    queries = np.stack([one(adapter.embed_query, item["query"], f"query {item['id']}")
                        for item in inputs.items])
    documents = np.stack([one(adapter.embed_document, chunk["raw_text"],
                              f"chunk {chunk['chunk_id']}") for chunk in inputs.chunks])
    # one() already holds every vector to candidate.dimension, so query and
    # document sides agree within the candidate by construction.
    return queries, documents


def k_boundary_ties(inputs, result, k_values):
    """§3.1.1 observation: exact score ties at the K cutoff, in S0 semantics."""
    rows = []
    for item, query in zip(inputs.items, result.queries):
        ranking = query.documents
        for k in k_values:
            if k >= len(ranking):
                # The whole ranking is inside top-K; there is no cutoff to cross.
                rows.append(dict(item_id=item["id"], k=k, boundary_score=None,
                                 tied_document_count=0, tied_document_ids=[],
                                 crosses_k_boundary=False, boundary_applicable=False))
                continue
            boundary = ranking[k - 1][1]
            tied = [d for d, score in ranking if score == boundary]
            rows.append(dict(item_id=item["id"], k=k, boundary_score=boundary,
                             tied_document_count=len(tied), tied_document_ids=tied,
                             crosses_k_boundary=ranking[k][1] == boundary,
                             boundary_applicable=True))
    return rows


def _scores(value):
    return dict(sufficiency=value["sufficiency"],
                document_recall_macro=value["document_recall_macro"],
                document_recall_micro=value["document_recall_micro"],
                quote_hit=_quote(value["quote_hit"]),
                per_item={identity: dict(
                    sufficiency=row.sufficiency, recall_hits=row.recall_hits,
                    relevant_total=row.relevant_total, reciprocal_rank=row.reciprocal_rank,
                    quote_hit=row.quote_hit) for identity, row in value["items"].items()})


def _quote(value):
    return dict(hits=value["hits"], denominator=value["denominator"], rate=value["rate"],
                not_applicable=value["not_applicable"],
                not_applicable_item_ids=list(value["not_applicable_item_ids"]),
                by_evidence_form={form: dict(
                    hits=segment["hits"], denominator=segment["denominator"],
                    rate=segment["rate"], not_applicable=segment["not_applicable"],
                    not_applicable_item_ids=list(segment["not_applicable_item_ids"]))
                    for form, segment in value["by_evidence_form"].items()})


def serialize_metrics(scores):
    """JSON projection of the metric return; no metric value is recomputed."""
    return dict(evaluable_item_ids=list(scores["evaluable_item_ids"]),
                evaluable_item_count=scores["evaluable_item_count"],
                k_values=list(scores["k_values"]), mrr=scores["mrr"],
                at_k={str(k): _scores(value) for k, value in scores["at_k"].items()})


def build_computation(candidate, inputs, result, scores, k_values, evidence):
    rankings = {item["id"]: [dict(document_id=d, score=s) for d, s in query.documents]
                for item, query in zip(inputs.items, result.queries)}
    ranking_lengths = sorted({len(r) for r in rankings.values()})
    return dict(
        candidate=dict(candidate_id=candidate.candidate_id, model=candidate.model,
                       revision=candidate.revision, config_sha256=candidate.identity(),
                       config=dict(sorted(asdict(candidate).items())),
                       stage1_evidence=evidence),
        inputs=dict(inputs.identities),
        controls=dict(parser=inputs.identities["p0_control"],
                      chunking=inputs.identities["c0_control"],
                      search_store=dict(control_id="S0", implementation=S0_IMPLEMENTATION,
                                        config=dict(S0_CONFIG))),
        metric_implementation=dict(implementation=METRICS_IMPLEMENTATION,
                                   **preflight.identity(ROOT / "scripts/stage2_metrics.py")),
        orchestration=dict(implementation="scripts.stage2_runner:run",
                           **preflight.identity(Path(__file__).resolve())),
        evaluation=dict(evaluable_item_ids=[i["id"] for i in inputs.items],
                        evaluable_item_count=len(inputs.items),
                        excluded_items=[dict(e) for e in inputs.excluded],
                        document_eligibility=[dict(d) for d in inputs.document_eligibility]),
        retrieval=dict(method="DENSE", k_values=list(k_values),
                       metadata_filtering=False,
                       query_count=len(inputs.items),
                       indexed_chunk_count=len(inputs.chunks),
                       document_count=len(inputs.document_ids),
                       ranking_lengths=ranking_lengths,
                       zero_chunk_document_ids=list(result.zero_chunk_document_ids)),
        metrics=serialize_metrics(scores),
        k_boundary_ties=k_boundary_ties(inputs, result, k_values),
        rankings=rankings,
    )


def result_destination(path):
    path = Path(path)
    resolved = (ROOT / path).resolve()
    root = ROOT / "evaluation/results"
    if path.is_absolute() or ".." in path.parts or not resolved.is_relative_to(root) \
            or resolved == root:
        raise Stage2Error("result path must be inside evaluation/results/")
    if resolved.exists():
        raise FileExistsError(resolved)
    return resolved


def write_result(path, result):
    """Publish complete canonical bytes atomically, never replacing an artifact."""
    resolved = result_destination(path)
    data = c0.canonical_bytes(result)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=resolved.parent, prefix=".stage2-",
                                         delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, resolved)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return c0.sha(data)


def accelerator_name(device):
    """Run Manifest Spec §9.3 records the accelerator model, not the device kind.

    Stage 1 already reports `torch.cuda.get_device_name()` (stage1_runner
    Observations); resolving it here keeps both stages' provenance comparable.
    """
    if device == "cpu":
        return None
    import torch

    if not torch.cuda.is_available():
        raise RuntimeUnavailable("CUDA is unavailable")
    return torch.cuda.get_device_name()


def run(candidate, path, *, device="cpu", cache_dir=None, loader=None,
        k_values=metrics.K_VALUES, input_loader=load_inputs,
        metadata_factory=stage1_runner.metadata, publish=write_result):
    """Execute one candidate end to end and publish the run artifact."""
    candidate.validate()
    require(device in ("cpu", "cuda"), "unsupported device")
    require(tuple(k_values) == tuple(sorted(set(k_values))) and all(
        type(k) is int and k > 0 for k in k_values), "K must be strictly increasing positives")
    result_destination(path)          # Reject the destination before costly work.
    evidence = stage1_evidence(candidate)
    inputs = input_loader()
    adapter = (loader or EmbeddingAdapter.from_cache)(
        candidate, device=device, cache_dir=cache_dir)
    require(adapter.candidate == candidate, "adapter candidate differs from the selection")

    queries, documents = embed(adapter, inputs)
    found = search(queries, documents, inputs.chunks, document_ids=inputs.document_ids)
    scores = metrics.evaluate(inputs.items,
                              {item["id"]: [d for d, _ in query.documents]
                               for item, query in zip(inputs.items, found.queries)},
                              parsed_texts=inputs.texts, k_values=k_values)

    computation = build_computation(candidate, inputs, found, scores, k_values, evidence)
    environment, provenance = metadata_factory(accelerator_name(device))
    artifact = dict(kind="STAGE_2_MINIMAL_RUN", stage="STAGE_2", computation=computation,
                    computation_sha256=c0.sha(c0.canonical_bytes(computation)),
                    environment=environment, provenance=provenance)
    return artifact, publish(path, artifact)


def snapshot_status(cache_dir):
    """Filesystem probe of the pinned Hub snapshots; loads nothing."""
    rows = []
    for candidate in CANDIDATES.values():
        folder = (Path(cache_dir) / ("models--" + candidate.model.replace("/", "--"))
                  / "snapshots" / candidate.revision)
        rows.append(dict(candidate_id=candidate.candidate_id, model=candidate.model,
                         revision=candidate.revision, available=folder.is_dir()))
    return rows


def check_inputs(cache_dir=None):
    """Dry run: verify every frozen input and stop before any embedding call."""
    inputs = load_inputs()
    summary = dict(
        evaluable_queries=len(inputs.items),
        excluded_items=[dict(item_id=e["item_id"], reason_code=e["reason_code"])
                        for e in inputs.excluded],
        indexed_chunks=len(inputs.chunks), documents=len(inputs.document_ids),
        shared_input_sha256=inputs.identities["shared_input_sha256"],
        k_values=list(metrics.K_VALUES),
        candidates=[dict(candidate_id=c.candidate_id, config_sha256=c.identity(),
                         stage1_evidence=stage1_evidence(c)) for c in CANDIDATES.values()],
        snapshots=snapshot_status(cache_dir) if cache_dir else None,
    )
    return inputs, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", choices=sorted(CANDIDATES))
    parser.add_argument("--result-path")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--cache-dir")
    parser.add_argument("--check-inputs", action="store_true",
                        help="Verify frozen inputs and candidate readiness; no embedding")
    args = parser.parse_args(argv)
    try:
        if args.check_inputs:
            _, summary = check_inputs(args.cache_dir)
            print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
            return 0
        if not args.candidate or not args.result_path:
            parser.error("--candidate and --result-path are required without --check-inputs")
        artifact, digest = run(CANDIDATES[args.candidate], args.result_path,
                               device=args.device, cache_dir=args.cache_dir)
        print(json.dumps(artifact["computation"]["metrics"]["at_k"], indent=2, sort_keys=True))
        print(f'PASS: {args.result_path}; SHA-256={digest}; '
              f'computation={artifact["computation_sha256"]}')
        return 0
    except RuntimeUnavailable as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        return 2
    except (Stage2Error, ValueError, OSError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
