"""Stage 1 input and proxy computation (Benchmark Plan §6.1).

Result serialization and validation live in stage1_results (Run Manifest §10.1).
The execution CLI delegates observation and persistence to stage1_runner.
Run: python -m scripts.stage1_screening --check-inputs
"""
import argparse
from dataclasses import dataclass
import hashlib
import json

from scripts import stage1_sample as sample
from scripts.corpus_tools import load_manifest
from scripts.golden_tools import load_items
from scripts.stage1_embeddings import EmbeddingHealthError, RuntimeUnavailable, validate_vector


@dataclass(frozen=True)
class Passage:
    item_id: str
    group_index: int
    evidence_index: int
    document_id: str
    quote: str
    topic: str

    @property
    def identity(self):
        # Existing Golden locator, scoped by Inputs.golden_sha256; not a new ID.
        return (self.item_id, self.group_index, self.evidence_index, self.document_id)


def identity_key(identity):
    return json.dumps(identity, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def rank_passages(rows):
    """Exact score descending, then existing locator's canonical JSON ascending."""
    import math

    rows = tuple(rows)
    keys = [identity_key(identity) for identity, _ in rows]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate passage identity")
    if any(type(score) not in (int, float) or not math.isfinite(score) for _, score in rows):
        raise ValueError("passage score must be finite")
    return tuple(sorted(rows, key=lambda row: (-row[1], identity_key(row[0]))))


@dataclass(frozen=True)
class Query:
    item_id: str
    text: str
    positive_indices: tuple[int, ...]
    negative_indices: tuple[int, ...]


@dataclass(frozen=True)
class Inputs:
    queries: tuple[Query, ...]
    passages: tuple[Passage, ...]
    sample_sha256: str
    golden_sha256: str
    corpus_sha256: str


def construct_inputs(selected_ids, items, documents, *, identities):
    """Resolve IDs; preserve quote text, array indices and sample order.

    Caller supplies canonical-validated inputs (load_inputs does this).
    Same-topic negatives are excluded even if a sufficient document has no quote.
    """
    by_id = {item["id"]: item for item in items}
    if len(by_id) != len(items) or not selected_ids or len(set(selected_ids)) != len(selected_ids):
        raise ValueError("duplicate item IDs or empty sample")
    passages, topics = [], {}
    for item_id in selected_ids:
        if item_id not in by_id:
            raise ValueError(f"sample ID does not resolve: {item_id}")
        item = by_id[item_id]
        topics[item_id] = set()
        start = len(passages)
        for gi, group in enumerate(item["evidence_groups"]):
            for ei, evidence in enumerate(group["items"]):
                doc = evidence["document_id"]
                topic = documents[doc]["topic_slug"]
                topics[item_id].add(topic)
                if evidence.get("quote", "").strip():
                    passages.append(Passage(item_id, gi, ei, doc, evidence["quote"], topic))
        if len(passages) == start:
            raise ValueError(f"selected item has no sufficient quote: {item_id}")
    queries = tuple(Query(
        item_id, by_id[item_id]["query"],
        tuple(i for i, p in enumerate(passages) if p.item_id == item_id),
        tuple(i for i, p in enumerate(passages)
              if p.item_id != item_id and p.topic not in topics[item_id]),
    ) for item_id in selected_ids)
    return Inputs(queries, tuple(passages), *identities)


def load_inputs():
    """Validate publication and BOTH frozen sample artifacts before resolving IDs."""
    expected, diagnostics = sample.build_sample()
    for path, value in ((sample.ARTIFACT, expected), (sample.DIAGNOSTICS, diagnostics)):
        if path.read_bytes() != sample.serialize(value):
            raise ValueError(f"frozen sample artifact mismatch: {path.name}")
    artifact = json.loads(sample.ARTIFACT.read_bytes())
    items = load_items(sample.GOLDEN)
    documents = {d["document_id"]: d for d in load_manifest(sample.CORPUS)}
    return construct_inputs(artifact["selected_item_ids"], items, documents, identities=(
        hashlib.sha256(sample.ARTIFACT.read_bytes()).hexdigest(),
        artifact["source_golden_sha256"], diagnostics["source_corpus_manifest_sha256"],
    ))


@dataclass(frozen=True)
class Proxy:
    item_id: str
    first_relevant_rank: int | None
    positive_score: float
    negative_score: float | None
    pair_margin: float | None
    pair_ordered: bool | None
    ranked_passages: tuple


def proxy(query, query_vector, passage_vectors, passages):
    import numpy as np

    scores = {i: float(np.dot(query_vector.astype(np.float64),
                              passage_vectors[i].astype(np.float64)))
              for i in query.positive_indices + query.negative_indices}
    positive = max(scores[i] for i in query.positive_indices)
    ranked = rank_passages((passages[i].identity, score) for i, score in scores.items())
    if not query.negative_indices:
        return Proxy(query.item_id, None, positive, None, None, None, ranked)
    negative = max(scores[i] for i in query.negative_indices)
    positives = {passages[i].identity for i in query.positive_indices}
    rank = next(i for i, (identity, _) in enumerate(ranked, 1) if identity in positives)
    return Proxy(query.item_id, rank, positive, negative, positive - negative, positive > negative, ranked)


@dataclass(frozen=True)
class ScreeningComputation:
    """In-memory health/proxy values; not sufficient for a completed run record."""
    judgment: str
    detail: str | None
    diagnostics: tuple[Proxy, ...] = ()
    repeated_input_exact: bool | None = None


def screen_in_memory(inputs, adapter):
    """Testable §6.1 core. Unexpected code/runtime exceptions propagate.

    The runner wraps calls with observation collection and result persistence.
    Repeat differences are observations, not an invented elimination threshold.
    """
    import numpy as np

    try:
        query_vectors = [validate_vector(adapter.embed_query(q.text), adapter.candidate.dimension,
                                         normalized=True) for q in inputs.queries]
        passage_vectors = [validate_vector(adapter.embed_document(p.quote), adapter.candidate.dimension,
                                           normalized=True) for p in inputs.passages]
        all_vectors = query_vectors + passage_vectors
        if not query_vectors or not passage_vectors:
            raise RuntimeUnavailable("screening input is incomplete")
        if all(np.array_equal(all_vectors[0], v) for v in all_vectors[1:]):
            raise EmbeddingHealthError("exact vector collapse across all required inputs")
        repeated = validate_vector(adapter.embed_query(inputs.queries[0].text),
                                   adapter.candidate.dimension, normalized=True)
        exact = bool(np.array_equal(query_vectors[0], repeated))
        values = tuple(proxy(q, v, passage_vectors, inputs.passages)
                       for q, v in zip(inputs.queries, query_vectors))
        return ScreeningComputation("PASS", None, values, exact)
    except EmbeddingHealthError as exc:
        return ScreeningComputation("FAIL", str(exc))
    except RuntimeUnavailable as exc:
        return ScreeningComputation("BLOCKED", str(exc))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-inputs", action="store_true", help="Validate inputs without model loading")
    from scripts.stage1_candidates import CANDIDATES
    parser.add_argument("--candidate", choices=CANDIDATES)
    parser.add_argument("--result-path")
    parser.add_argument("--device", choices=['cpu', 'cuda'], default='cpu')
    parser.add_argument("--cache-dir")
    parser.add_argument("--dirty-patch", help="Existing patch capturing all tracked/untracked source changes")
    args = parser.parse_args(argv)
    if not args.check_inputs:
        if not args.candidate or not args.result_path:
            print("Specify --check-inputs or both --candidate and --result-path")
            return 2
        from scripts.stage1_candidates import CANDIDATES
        from scripts.stage1_runner import run, metadata
        try:
            result, digest = run(CANDIDATES[args.candidate], args.result_path,
                                 device=args.device, cache_dir=args.cache_dir,
                                 metadata_factory=lambda accelerator: metadata(accelerator, dirty_patch=args.dirty_patch))
        except (ValueError, OSError) as exc:
            print(f"EXECUTION ERROR: {exc}")
            return 1
        print(f"{result['status']}: {args.result_path} sha256={digest}")
        return {'PASS': 0, 'FAIL': 1, 'BLOCKED': 2}[result['status']]
    try:
        inputs = load_inputs()
    except (ValueError, OSError) as exc:
        print(f"INPUT CHECK BLOCKED: {exc}")
        return 1
    print(f"PASS: {len(inputs.queries)} queries, {len(inputs.passages)} sufficient quote passages; no inference")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
