"""Candidate-independent exact search; Benchmark Plan §3.1.1 / §5.

Input rows align with chunks and queries respectively. Caller owns eligibility,
embedding generation, K/K_max slicing and metrics. No metadata is consulted.
"""
from dataclasses import dataclass
from collections.abc import Mapping
from types import MappingProxyType

import numpy as np

CONFIG = MappingProxyType(dict(
    implementation="NumPy in-memory", similarity="cosine", search="exhaustive",
    dtype="float64", normalization="row max-absolute scaling then L2",
    reduction="per-query elementwise product and row sum",
    aggregation="document max over all indexed chunks",
    ordering="score descending; exact ties document_id Unicode lexical ascending",
    metadata_filtering=False,
))


@dataclass(frozen=True)
class QueryRanking:
    chunk_scores: tuple[tuple[str, float], ...]  # chunk_id lexical order
    documents: tuple[tuple[str, float], ...]  # full deduplicated ranking


@dataclass(frozen=True)
class SearchResult:
    queries: tuple[QueryRanking, ...]  # input query row order
    zero_chunk_document_ids: tuple[str, ...]  # observation, not eligibility


def _ids(values, label):
    values = list(values)
    if any(not isinstance(v, str) or not v.strip() for v in values):
        raise ValueError(f"invalid {label}")
    if len(set(values)) != len(values):
        raise ValueError(f"duplicate {label}")
    return values


def _unit_rows(values, label):
    raw = np.asarray(values)
    if raw.ndim != 2 or raw.shape[1] == 0 or raw.dtype.kind not in "fiu":
        raise ValueError(f"{label} must be a real numeric matrix with positive dimension")
    with np.errstate(over="ignore", invalid="ignore"):
        matrix = np.array(raw, dtype=np.float64, order="C", copy=True)
    if not np.isfinite(matrix).all():
        raise ValueError(f"{label} contains NaN/Inf or unrepresentable values")
    scale = np.max(np.abs(matrix), axis=1, keepdims=True)
    if np.any(scale == 0):
        raise ValueError(f"{label} contains zero-norm vectors")
    # Scaling avoids overflow/underflow for finite nonzero float64 inputs.
    scaled = matrix / scale
    return scaled / np.sqrt(np.sum(scaled * scaled, axis=1, keepdims=True))


def search(query_vectors, chunk_vectors, chunks, *, document_ids):
    """Search every supplied chunk; return full rankings for a (Q, D) query matrix.

    chunk_vectors is (N, D), aligned with N C0-style mappings containing unique
    chunk_id and document_id. Extra metadata is ignored. document_ids lists the
    caller's document domain solely to report documents with no indexed chunks;
    chunks outside that domain are errors, never silently filtered.
    Empty indexes (0, D) yield empty rankings and all domain IDs as zero-chunk.
    """
    chunks = list(chunks)
    if any(not isinstance(c, Mapping) or "chunk_id" not in c or "document_id" not in c
           for c in chunks):
        raise ValueError("invalid chunk identity mapping")
    ids = _ids((c["chunk_id"] for c in chunks), "chunk_id")
    domain = set(_ids(document_ids, "document_id"))
    owners = [c["document_id"] for c in chunks]
    if any(not isinstance(d, str) or not d.strip() or d not in domain for d in owners):
        raise ValueError("invalid or out-of-domain chunk document_id")
    queries = _unit_rows(query_vectors, "queries")
    vectors = _unit_rows(chunk_vectors, "chunks")
    if vectors.shape != (len(chunks), queries.shape[1]):
        raise ValueError("query/chunk dimension or chunk row count mismatch")
    order = sorted(range(len(ids)), key=ids.__getitem__)
    vectors = vectors[order]
    results = []
    for query in queries:
        scores = np.sum(vectors * query, axis=1)
        if not np.isfinite(scores).all():
            raise ValueError("non-finite cosine score")
        document_scores = {}
        chunk_scores = []
        for i, score in zip(order, scores):
            score = float(score)
            chunk_scores.append((ids[i], score))
            d = owners[i]
            document_scores[d] = max(document_scores.get(d, -np.inf), score)
        ranking = tuple(sorted(document_scores.items(), key=lambda row: (-row[1], row[0])))
        results.append(QueryRanking(tuple(chunk_scores), ranking))
    return SearchResult(tuple(results), tuple(sorted(domain - set(owners))))
