"""Minimal Stage 3 orchestration; Benchmark Plan §6.3.

Wiring only, exactly like the Stage 2 runner it sits beside. Every component it
drives already exists: the frozen P0 report and C0 chunks, the Stage 3 chunking
variants, the Stage 1 candidate configs and EmbeddingAdapter, S0 exact search
and the Stage 2 metric module. This module defines no parser, chunking, search,
ranking, eligibility or metric behaviour of its own.

What Stage 3 changes against Stage 2 is one thing: chunking joins embedding as
a candidate variable (Plan §6.3, Run Manifest Spec §5.3/§6). Everything else —
corpus, Golden, P0, S0, K, K_max, the evaluation partition, document ranking
and tie-break semantics — stays frozen, and this runner fails closed when any
of it drifts.

Deliberate non-duplication. `_eligibility` and `_partition` are imported from
`stage2_runner` rather than copied, because they are Plan §4.1/§4.3 semantics
and a second copy could drift. They are private names, and importing them is
the *cheaper* mistake: promoting them to public would edit `stage2_runner.py`,
whose bytes the published Stage 2 artifacts record as
`computation.orchestration.sha256`. That file is therefore left untouched.

The C0 arm is the control for the harness itself, not just for chunking: run
with `--variant C0`, this runner must reproduce the published Stage 2 metrics
exactly. A C1/C2 number produced by a harness that cannot do that means
nothing, so validate C0 before running anything else.

The published artifact is this runner's own reproducibility record, not a
canonical Stage 3 result contract; Run Manifest Spec §10 still declares that
field-level schema an Open Question. See CONTRACT_NOTES.

Run: python -m scripts.stage3_runner --candidate bge-m3 --variant C1 \
         --result-path evaluation/results/stage3-bge-m3-c1-<rev>.json
"""
import argparse
from dataclasses import asdict, dataclass
import json
from pathlib import Path
import sys
from types import MappingProxyType

from scripts import c0_chunker as c0
from scripts import c0_tokenizer_preflight as preflight
from scripts import stage1_runner
from scripts import stage1_sample as sample
from scripts import stage2_metrics as metrics
from scripts import stage2_runner as stage2
from scripts import stage3_chunker as cx
from scripts.golden_tools import load_items
from scripts.s0_search import CONFIG as S0_CONFIG, search
from scripts.stage1_candidates import CANDIDATES
from scripts.stage1_embeddings import RuntimeUnavailable

ROOT = c0.ROOT
GOLDEN = stage2.GOLDEN
CORPUS = stage2.CORPUS
S0_IMPLEMENTATION = stage2.S0_IMPLEMENTATION
METRICS_IMPLEMENTATION = stage2.METRICS_IMPLEMENTATION
CHUNKER_IMPLEMENTATION = "scripts.stage3_chunker:build_chunks"

# Plan §3.4 requires every directly compared run to share one K_max. Stage 2
# recorded no `k_max` field; its artifacts show `ranking_lengths == [7]`, i.e.
# MRR over the complete 7-document ranking. Stage 3 pins that value explicitly
# and checks it against the actual document domain rather than trusting it.
K_MAX = 7

# Derived every run and compared; never substituted for the derivation itself.
FROZEN_BASELINE = MappingProxyType(dict(
    evaluable_item_count=12,
    unanswerable_item_ids=("gd-010", "gd-011", "gd-014"),
    no_eligible_evidence_group_item_ids=(),
    document_count=7,
))

# S0 must be identical across the whole comparable series (Plan §5.3); a change
# starts a new series instead of a new run.
S0_CONFIG_SHA256 = "29f275f5c60506a93b63262aee3c9ff6f49d757ffcd703d686f9eeda21d9e1e2"

# Recorded in every artifact. These are disclosures about the state of the
# canonical contracts, not new contract text; no document is redefined here.
CONTRACT_NOTES = MappingProxyType(dict(
    k_max=("Plan §3.4 requires one K_max per directly compared series. Stage 2 artifacts "
           "record no k_max field; 7 is derived from their ranking_lengths=[7] (the whole "
           "benchmark-eligible document domain) and is pinned and asserted here."),
    benchmark_series_id=("Run Manifest Spec §7 requires benchmark_series_id, but the published "
                         "Stage 2 artifacts carry no such field and no series id has been "
                         "assigned in this repository. Stage 3 does not invent one."),
    result_artifact_schema=("Run Manifest Spec §10 lists the Stage 2/3 result artifact "
                            "field-level schema as an Open Question. This artifact is the "
                            "runner's own reproducibility record, not a canonical contract."),
    run_manifest_yaml=("Run Manifest Spec §3 places manifests at evaluation/manifests/"
                       "run-{run_id}.yaml. No manifest and no manifest validator exist in this "
                       "repository (§14 open task); Stage 2 recorded provenance inside its "
                       "result artifact and Stage 3 does the same. No YAML is produced."),
    tokenizer_guard=("The frozen C0 tokenizer preflight is C0-only and measured overflow_count=0 "
                     "at a maximum chunk length of 800 characters against each candidate's "
                     "max_length. C1 halves chunk_size and C2 leaves it unchanged, so neither "
                     "can exceed a ceiling 800 characters already cleared. The runner asserts "
                     "the derived maximum against the published C0 chunk report instead of "
                     "re-running the tokenizers."),
    chunk_payload=("evaluation/chunked is a protected path of the frozen C0 revision "
                   "(c0_tokenizer_preflight.validate_revision), so C1/C2 payloads are never "
                   "committed. They are re-derived deterministically each run and only their "
                   "SHA-256, counts and control record reach this artifact."),
))


class Stage3Error(ValueError):
    """Input, invariant or orchestration failure; never a candidate judgment."""


def require(condition, message):
    if not condition:
        raise Stage3Error(message)


@dataclass(frozen=True)
class Stage3Inputs:
    items: tuple            # evaluable Golden items, item_id ascending
    excluded: tuple         # §8.2 exclusion records, item_id ascending
    chunks: tuple           # canonical variant order, eligible documents only
    document_ids: tuple     # benchmark-eligible document domain, sorted
    document_eligibility: tuple
    texts: MappingProxyType
    identities: MappingProxyType
    chunking: MappingProxyType   # §4.3 control record for this variant


def _check_baseline(variant, evaluable, excluded, chunks, document_ids):
    """Refuse to run if the derived partition drifted from the frozen baseline."""
    def ids(reason):
        return tuple(e["item_id"] for e in excluded if e["reason_code"] == reason)
    derived = dict(evaluable_item_count=len(evaluable),
                   unanswerable_item_ids=ids(stage2.UNANSWERABLE),
                   no_eligible_evidence_group_item_ids=ids(stage2.NO_ELIGIBLE_EVIDENCE_GROUP),
                   document_count=len(document_ids))
    for key, expected in FROZEN_BASELINE.items():
        require(derived[key] == expected,
                f"derived {key}={derived[key]!r} differs from frozen baseline {expected!r}")
    expected = cx.FROZEN_CHUNK_COUNTS[variant.control_id]
    require(len(chunks) == expected,
            f"derived {variant.control_id} chunk_count={len(chunks)} differs from the "
            f"frozen baseline {expected!r}")


def token_guard(variant, chunk_report, chunks, preflight_report):
    """§OD-7: reuse the frozen C0 preflight's evidence instead of re-tokenizing."""
    require(preflight_report["verdict"] == "PASS", "tokenizer preflight is not PASS")
    require(all(c["summary"]["overflow_count"] == 0 for c in preflight_report["candidates"]),
            "tokenizer preflight recorded an overflowing C0 chunk")
    ceiling = chunk_report["summary"]["max_chunk_char_length"]
    observed = max((c["character_length"] for c in chunks), default=0)
    require(observed <= ceiling,
            f"{variant.control_id} max chunk length {observed} exceeds the preflighted "
            f"C0 ceiling {ceiling}")
    return dict(preflighted_c0_max_chunk_char_length=ceiling,
                variant_max_chunk_char_length=observed,
                preflight_verdict=preflight_report["verdict"],
                basis=CONTRACT_NOTES["tokenizer_guard"])


def load_inputs(variant):
    """Load and verify every frozen Stage 3 input; candidate-independent."""
    variant.validate()
    # Also runs validate_revision(): the frozen C0 revision's protected paths
    # (chunker, parser, candidate configs, evaluation/*, locks) must be intact.
    c0_chunks, chunk_report = preflight.load_chunks()
    parse_report, texts = c0.load_inputs()

    golden_bytes = GOLDEN.read_bytes()
    corpus_manifest = CORPUS / "manifest.jsonl"
    golden_sha = c0.sha(golden_bytes)
    corpus_sha = c0.sha(corpus_manifest.read_bytes())
    # Reuse the identities already frozen for Stage 1/2 rather than restating them.
    require(golden_sha == sample.GOLDEN_SHA256, "Golden identity differs from the frozen dataset")
    require(corpus_sha == sample.CORPUS_SHA256, "corpus identity differs from the frozen manifest")

    report = json.loads((ROOT / preflight.REPORT).read_bytes())
    preflight.validate_report_identity(report)
    shared = c0.sha(c0.canonical_bytes(preflight.raw_identity(c0_chunks)))
    require(shared == report["shared_input"]["checked_input_sha256"],
            "C0 shared-input identity differs from the tokenizer preflight evidence")

    # Every run, whatever its variant, re-proves that the generic slicer reduces
    # to the frozen control at (800, 0). C1/C2 evidence is void without it.
    control_chunks, control_record = cx.derive(cx.VARIANTS["C0"], parse_report["documents"], texts)
    require(c0.canonical_bytes(control_chunks) == c0.canonical_bytes(c0_chunks),
            "the Stage 3 chunker does not reproduce the frozen C0 payload")

    if variant.control_id == "C0":
        chunks, chunking = control_chunks, control_record
    else:
        chunks, chunking = cx.derive(variant, parse_report["documents"], texts)

    eligibility = stage2._eligibility(parse_report)
    eligible = {row["document_id"] for row in eligibility if row["eligible"]}
    evaluable, excluded = stage2._partition(load_items(GOLDEN), eligible)
    indexed = stage2.indexed_chunks(chunks, eligible)
    _check_baseline(variant, evaluable, excluded, indexed, eligible)
    guard = token_guard(variant, chunk_report, indexed, report)

    return Stage3Inputs(
        items=tuple(evaluable), excluded=tuple(excluded), chunks=indexed,
        document_ids=tuple(sorted(eligible)), document_eligibility=tuple(eligibility),
        texts=MappingProxyType({d: texts[d] for d in sorted(eligible)}),
        chunking=MappingProxyType(dict(chunking, token_guard=guard)),
        identities=MappingProxyType(dict(
            golden=dict(path=GOLDEN.relative_to(ROOT).as_posix(), sha256=golden_sha),
            corpus=dict(path=corpus_manifest.relative_to(ROOT).as_posix(), sha256=corpus_sha),
            parse_report=preflight.identity(ROOT / "evaluation/parsed/pilot-v0.1/parse-report.json"),
            c0_chunk_report=preflight.identity(c0.OUTPUT / "chunk-report.json"),
            c0_chunk_payload=preflight.identity(c0.OUTPUT / "chunks/common.json"),
            tokenizer_preflight=preflight.identity(ROOT / preflight.REPORT),
            shared_input_sha256=shared,
            p0_control=parse_report["control"],
            c0_control=chunk_report["control"],
        )))


def comparable_run(inputs, k_values, k_max):
    """Plan §5.3 / Run Manifest §6: fail closed when a frozen axis moved.

    Everything checked here is frozen for the whole Stage 3 matrix. Chunking is
    absent on purpose — it is the variable, and its own drift guard is the
    per-variant chunk count in `_check_baseline`.
    """
    require(inputs.identities["p0_control"]["config_sha256"] == c0.P0_CONFIG_SHA,
            "P0 configuration differs from the frozen baseline")
    require(inputs.identities["p0_control"]["control_id"] == "P0", "parser is not P0")
    require(c0.sha(c0.canonical_bytes(dict(S0_CONFIG))) == S0_CONFIG_SHA256,
            "S0 configuration changed; Plan §5.3 makes this a new benchmark series")
    require(tuple(k_values) == tuple(metrics.K_VALUES),
            f"K set differs from the Stage 2 protocol default {tuple(metrics.K_VALUES)!r}")
    require(k_max == K_MAX and k_max >= max(k_values),
            f"K_max must stay at the Stage 2 value {K_MAX}")
    require(len(inputs.document_ids) == k_max,
            "K_max must equal the full document ranking length used by Stage 2")
    return dict(
        frozen_axes=dict(
            golden=dict(inputs.identities["golden"]), corpus=dict(inputs.identities["corpus"]),
            parser=dict(inputs.identities["p0_control"]),
            search_store=dict(control_id="S0", implementation=S0_IMPLEMENTATION,
                              config=dict(S0_CONFIG), config_sha256=S0_CONFIG_SHA256),
            k_values=list(k_values), k_max=k_max,
            evaluable_item_ids=[i["id"] for i in inputs.items],
            document_ids=list(inputs.document_ids)),
        candidate_variables=["embedding", "chunking"])


def build_computation(candidate, variant, inputs, result, scores, k_values, evidence, comparable):
    rankings = {item["id"]: [dict(document_id=d, score=s) for d, s in query.documents]
                for item, query in zip(inputs.items, result.queries)}
    ranking_lengths = sorted({len(r) for r in rankings.values()})
    chunking = dict(inputs.chunking)
    return dict(
        candidate=dict(candidate_id=candidate.candidate_id, model=candidate.model,
                       revision=candidate.revision, config_sha256=candidate.identity(),
                       config=dict(sorted(asdict(candidate).items())),
                       stage1_evidence=evidence),
        chunking_variant=dict(control_id=variant.control_id, chunk_size=variant.chunk_size,
                              overlap=variant.overlap, stride=variant.stride,
                              config_sha256=variant.config_sha256()),
        inputs=dict(inputs.identities),
        controls=dict(parser=inputs.identities["p0_control"],
                      chunking=chunking,
                      search_store=dict(control_id="S0", implementation=S0_IMPLEMENTATION,
                                        config=dict(S0_CONFIG))),
        comparable_run=comparable,
        metric_implementation=dict(implementation=METRICS_IMPLEMENTATION,
                                   **preflight.identity(ROOT / "scripts/stage2_metrics.py")),
        chunker_implementation=dict(implementation=CHUNKER_IMPLEMENTATION,
                                    **preflight.identity(ROOT / "scripts/stage3_chunker.py")),
        orchestration=dict(implementation="scripts.stage3_runner:run",
                           **preflight.identity(Path(__file__).resolve())),
        evaluation=dict(evaluable_item_ids=[i["id"] for i in inputs.items],
                        evaluable_item_count=len(inputs.items),
                        excluded_items=[dict(e) for e in inputs.excluded],
                        document_eligibility=[dict(d) for d in inputs.document_eligibility]),
        retrieval=dict(method="DENSE", k_values=list(k_values), k_max=K_MAX,
                       metadata_filtering=False,
                       query_count=len(inputs.items),
                       indexed_chunk_count=len(inputs.chunks),
                       document_count=len(inputs.document_ids),
                       ranking_lengths=ranking_lengths,
                       zero_chunk_document_ids=list(result.zero_chunk_document_ids)),
        metrics=stage2.serialize_metrics(scores),
        k_boundary_ties=stage2.k_boundary_ties(inputs, result, k_values),
        rankings=rankings,
    )


def run(candidate, variant, path, *, device="cpu", cache_dir=None, loader=None,
        k_values=metrics.K_VALUES, input_loader=load_inputs,
        metadata_factory=stage1_runner.metadata, publish=stage2.write_result):
    """Execute one (embedding, chunking) cell end to end and publish it."""
    candidate.validate()
    variant.validate()
    require(device in ("cpu", "cuda"), "unsupported device")
    require(tuple(k_values) == tuple(sorted(set(k_values))) and all(
        type(k) is int and k > 0 for k in k_values), "K must be strictly increasing positives")
    stage2.result_destination(path)   # Reject the destination before costly work.
    evidence = stage2.stage1_evidence(candidate)
    inputs = input_loader(variant)
    comparable = comparable_run(inputs, k_values, K_MAX)
    adapter = (loader or _load_adapter)(candidate, device=device, cache_dir=cache_dir)
    require(adapter.candidate == candidate, "adapter candidate differs from the selection")

    queries, documents = stage2.embed(adapter, inputs)
    found = search(queries, documents, inputs.chunks, document_ids=inputs.document_ids)
    scores = metrics.evaluate(inputs.items,
                              {item["id"]: [d for d, _ in query.documents]
                               for item, query in zip(inputs.items, found.queries)},
                              parsed_texts=inputs.texts, k_values=k_values)

    computation = build_computation(candidate, variant, inputs, found, scores, k_values,
                                    evidence, comparable)
    environment, provenance = metadata_factory(stage2.accelerator_name(device))
    artifact = dict(kind="STAGE_3_MINIMAL_RUN", stage="STAGE_3", computation=computation,
                    computation_sha256=c0.sha(c0.canonical_bytes(computation)),
                    contract_notes=dict(CONTRACT_NOTES),
                    environment=environment, provenance=provenance)
    return artifact, publish(path, artifact)


def _load_adapter(candidate, *, device, cache_dir):
    from scripts.stage1_embeddings import EmbeddingAdapter

    return EmbeddingAdapter.from_cache(candidate, device=device, cache_dir=cache_dir)


def check_inputs(variant, cache_dir=None):
    """Dry run: verify every frozen input and stop before any embedding call."""
    inputs = load_inputs(variant)
    summary = dict(
        variant=dict(control_id=variant.control_id, chunk_size=variant.chunk_size,
                     overlap=variant.overlap, config_sha256=variant.config_sha256()),
        evaluable_queries=len(inputs.items),
        excluded_items=[dict(item_id=e["item_id"], reason_code=e["reason_code"])
                        for e in inputs.excluded],
        indexed_chunks=len(inputs.chunks), documents=len(inputs.document_ids),
        chunk_payload_sha256=inputs.chunking["payload"]["sha256"],
        per_document_chunk_count={d["document_id"]: d["chunk_count"]
                                  for d in inputs.chunking["documents"]},
        token_guard=dict(inputs.chunking["token_guard"]),
        comparable_run=comparable_run(inputs, metrics.K_VALUES, K_MAX),
        candidates=[dict(candidate_id=c.candidate_id, config_sha256=c.identity(),
                         stage1_evidence=stage2.stage1_evidence(c)) for c in CANDIDATES.values()],
        snapshots=stage2.snapshot_status(cache_dir) if cache_dir else None,
    )
    return inputs, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", choices=sorted(CANDIDATES))
    parser.add_argument("--variant", choices=sorted(cx.VARIANTS), required=True)
    parser.add_argument("--result-path")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--cache-dir")
    parser.add_argument("--check-inputs", action="store_true",
                        help="Verify frozen inputs and variant readiness; no embedding")
    args = parser.parse_args(argv)
    variant = cx.VARIANTS[args.variant]
    try:
        if args.check_inputs:
            _, summary = check_inputs(variant, args.cache_dir)
            print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
            return 0
        if not args.candidate or not args.result_path:
            parser.error("--candidate and --result-path are required without --check-inputs")
        artifact, digest = run(CANDIDATES[args.candidate], variant, args.result_path,
                               device=args.device, cache_dir=args.cache_dir)
        print(json.dumps(artifact["computation"]["metrics"]["at_k"], indent=2, sort_keys=True))
        print(f'PASS: {args.result_path}; SHA-256={digest}; '
              f'computation={artifact["computation_sha256"]}')
        return 0
    except RuntimeUnavailable as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        return 2
    except (Stage3Error, cx.ChunkError, ValueError, OSError) as exc:
        print(f"FAILED: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
