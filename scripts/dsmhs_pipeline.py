#!/usr/bin/env python3
"""Automated document pipeline: collect → parse → verify → manifest → chunk → embed → index.

One command (`python -m scripts.dsmhs_pipeline run ...`) takes what the school-site crawlers
(`dsmhs_site`, `doc_crawler`) have stored and carries it to a verified *candidate* corpus package and a
verified *test* index. Nothing here touches the operating corpus or index; `promote` is a separate,
explicit step.

Scope and clearance
    `collection-policy.json` names the site scopes that are processed (host + path prefixes + which kinds)
    and, per scope, the sources held back because they are protected expression rather than public facts.
    Each snapshot needs its own recorded clearance. The crawlers check robots.txt and access; the
    personal-data check stays here.

Stages and what each one keeps
    intake      every stored page version / attachment version becomes an item
    verify      scope → source check → raw integrity → production parse + C0 chunk → PII → duplicates
    manifest    `manifest.jsonl` + `raw/` in a staging package; ids are `{topic}-v{n}`, never invented dates
    validate    both M-series validators; a failing package is never promoted
    embed       a content-addressed cache: a chunk text is embedded once per embedder identity
    index       the production indexing path on a *test* index, then self-retrieval and Citation probes

Failure keeps the last good state: the candidate package is built in a staging directory and replaces
`candidate/` only after every check passed; the previous one is kept as `candidate.prev/`.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence
from urllib.parse import urlparse

from scripts import corpus_tools
from scripts import doc_crawler as dc
from scripts import dsmhs_posts as dp
from scripts import dsmhs_site as ds

POLICY_SCHEMA = 1
DEFAULT_POLICY = Path(__file__).resolve().parents[1] / "evaluation" / "crawl" / "collection-policy.json"
KINDS = frozenset({"page_body", "page_attachment"})

# quarantine reasons (a document is held back, with the reason, never silently dropped)
NO_SCOPE_POLICY = "NO_SCOPE_POLICY"
PROTECTED_EXPRESSION = "PROTECTED_EXPRESSION"
NOT_COVERED = "NOT_COVERED"
SOURCE_UNVERIFIED = "SOURCE_UNVERIFIED"
INTEGRITY_FAILED = "INTEGRITY_FAILED"
PARSE_FAILED = "PARSE_FAILED"
NO_CHUNKS = "NO_CHUNKS"
PII_SUSPECTED = "PII_SUSPECTED"
TERMS_UNVERIFIED = "TERMS_UNVERIFIED"
VERSION_GAP = "VERSION_GAP"
STORE_UNREADABLE = "STORE_UNREADABLE"
NOT_STORED = "NOT_STORED"  # the crawler rejected it before storing (empty body, source mismatch, duplicate text, ...)

_STORED = {"NEW", "CHANGED", "UNCHANGED"}
_SAFE = re.compile(r"[^a-z0-9]+")


class PolicyError(ValueError):
    """The collection policy is malformed. Refused whole: a half-read policy would guess."""


# --------------------------------------------------------------------------- site / scope policy

@dataclass(frozen=True)
class Scope:
    scope_id: str
    host: str
    path_prefixes: tuple[str, ...]
    covers: frozenset[str]
    excluded_sources: dict[str, str]   # source_key -> why it is held back (protected expression, not a public fact)

    def matches(self, url: str) -> bool:
        parts = urlparse(url)
        return parts.hostname == self.host and any(parts.path.startswith(p) for p in self.path_prefixes)


@dataclass(frozen=True)
class Policy:
    scopes: tuple[Scope, ...]
    sha256: str

    def scope_for(self, url: str) -> Scope | None:
        return next((s for s in self.scopes if s.matches(url)), None)


def load_policy(path: Path) -> Policy:
    raw = Path(path).read_bytes()
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise PolicyError(f"{path}: not valid JSON: {exc}") from None
    if not isinstance(doc, dict) or doc.get("schema") != POLICY_SCHEMA or not isinstance(doc.get("scopes"), list):
        raise PolicyError(f"{path}: expected {{'schema': {POLICY_SCHEMA}, 'scopes': [...]}}")
    scopes = []
    for row in doc["scopes"]:
        try:
            scope = Scope(row["scope_id"], row["host"], tuple(row["path_prefixes"]), frozenset(row["covers"]),
                          dict(row.get("excluded_sources", {})))
        except (KeyError, TypeError, ValueError) as exc:
            raise PolicyError(f"{path}: a scope is malformed: {exc}") from None
        if not (scope.scope_id and scope.host and scope.path_prefixes and all(p.startswith("/") for p in scope.path_prefixes)):
            raise PolicyError(f"{path}: scope {scope.scope_id!r} needs a host and path prefixes starting with '/'")
        if not scope.covers or not scope.covers <= KINDS:
            raise PolicyError(f"{path}: scope {scope.scope_id} covers must be a non-empty subset of {sorted(KINDS)}")
        if not all(isinstance(why, str) and why.strip() for why in scope.excluded_sources.values()):
            raise PolicyError(f"{path}: scope {scope.scope_id}: every excluded source needs a reason")
        scopes.append(scope)
    return Policy(tuple(scopes), hashlib.sha256(raw).hexdigest())


# --------------------------------------------------------------------------- intake

@dataclass
class Item:
    source_key: str            # dsmhs-page-0102  |  dsmhs-page-0102/file.pdf
    kind: str                  # page_body | page_attachment
    ordinal: int               # version number inside its own source
    source_type: str           # TXT | PDF | HWP | HWPX
    title: str
    source_url: str
    attachment_name: str | None
    published_at: str | None
    data: bytes
    sha256: str
    topic: str
    provenance: dict[str, Any] = field(default_factory=dict)
    source_ok: bool = True

    @property
    def label(self) -> str:
        return f"{self.source_key} v{self.ordinal}"

    @property
    def document_id(self) -> str:
        return f"{self.topic}-v{self.ordinal}"


@dataclass
class Held:
    source_key: str
    version: int | None
    reason: str
    detail: str = ""
    scope_id: str | None = None


def _slug(name: str) -> str:
    return hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]


def intake(store: ds.PageStore) -> tuple[list[Item], list[Held]]:
    """Every stored version of every page and attachment, plus what the crawler refused to store."""
    items: list[Item] = []
    held: list[Held] = []
    for key in store.keys():
        try:
            post = store.load_post(key)
            for summary in (post or {}).get("versions", []):
                data, meta = store.read_version(key, summary["version"])
                version = summary["version"]
                approval = next((a for a in reversed(post.get("approvals", []))
                                 if a.get("version") == version), {})
                clearance = approval.get("terms_clearance")
                if issue := ds._clearance_problems(clearance):
                    held.append(Held(key, version, TERMS_UNVERIFIED, issue))
                    continue
                digest = meta["raw_sha256"]
                if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                        or digest != summary.get("raw_sha256")
                        or not store.raw_path(digest).is_file()
                        or hashlib.sha256(store.raw_path(digest).read_bytes()).hexdigest() != digest):
                    held.append(Held(key, version, INTEGRITY_FAILED, "original HTML missing or changed"))
                    continue
                clearance_hash = hashlib.sha256(json.dumps(clearance, sort_keys=True).encode()).hexdigest()
                expected = version - 1 if version > 1 else None
                if meta["previous_version"] != expected or summary["previous_version"] != expected:
                    held.append(Held(key, version, VERSION_GAP, "inconsistent predecessor"))
                    continue
                items.append(Item(key, "page_body", summary["version"], "TXT", meta["title"], meta["source_url"], None,
                                  meta.get("published_at"), data, hashlib.sha256(data).hexdigest(), key,
                                  {"menu": meta["menu"], "collected_at": meta["collected_at"],
                                   "terms_clearance_sha256": clearance_hash,
                                   "previous_version": expected, "raw_html_sha256": digest,
                                   "content_sha256": meta["content_sha256"], "terms_at_collection": meta["terms"]["status"],
                                   "breadcrumb_path": meta["source_check"]["breadcrumb_path"]},
                                  source_ok=meta["source_check"]["verified"] is True))
        except (dp.StoreError, OSError, KeyError, ValueError) as exc:
            held.append(Held(key, None, STORE_UNREADABLE, str(exc)))
    pages = {i.source_key: i for i in items if i.kind == "page_body"}
    try:
        entries = store.crawl.load()["entries"]
    except (dc.CorpusError, OSError, ValueError) as exc:
        entries, held = {}, held + [Held("crawl-state", None, STORE_UNREADABLE, str(exc))]
    for entry_key, entry in sorted(entries.items()):
        page = entry["post_id"]
        for number, version in enumerate(entry["history"], start=1):
            try:
                data = (store.crawl.root / version["local_path"]).read_bytes()
                ok = hashlib.sha256(data).hexdigest() == version["sha256"]
            except OSError as exc:
                held.append(Held(entry_key, number, STORE_UNREADABLE, str(exc)))
                continue
            name = entry["attachment_name"]
            items.append(Item(entry_key, "page_attachment", number, entry["source_type"], name, entry["source_url"], name,
                              entry.get("published_at"), data, version["sha256"], f"{page}-file-{_slug(name)}",
                              {"parent_page": page, "attachment_url": entry.get("attachment_url"),
                               "collected_at": version["collected_at"]},
                              source_ok=ok and page in pages and pages[page].source_ok and pages[page].source_url == entry["source_url"]))
    held += _not_stored(store, {i.source_key for i in items})
    return items, held


def _not_stored(store: ds.PageStore, stored_keys: set[str]) -> list[Held]:
    """Pages the crawler itself refused (its latest run says so): they never become items, but they are listed."""
    out: list[Held] = []
    reviews = store.root / "reviews.jsonl"
    if reviews.is_file():
        for line in reviews.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            out.append(Held(row["page_key"], None, PII_SUSPECTED, "kinds: " + ", ".join(sorted(row["pattern_counts"]))))
    runs = store.root / "runs.jsonl"
    latest: dict[str, dict[str, Any]] = {}
    if runs.is_file():
        for line in runs.read_text(encoding="utf-8").splitlines():
            for page in json.loads(line)["pages"]:
                latest[page["page_key"]] = page
    flagged = {h.source_key for h in out}
    for key, page in sorted(latest.items()):
        if page["status"] not in _STORED and key not in stored_keys and key not in flagged:
            out.append(Held(key, None, NOT_STORED, f"{page['status']}: {page.get('detail') or ''}".strip()))
    return out


# --------------------------------------------------------------------------- verify

def _parser(pdftotext: str | None, hwp_python: str | None):
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_parser

    extra: dict[str, Any] = {}
    if pdftotext:
        extra["pdftotext_path"] = pdftotext
    if hwp_python:
        extra["hwp_python_path"] = hwp_python
    return build_parser(Settings(app_name="dsmhs-pipeline", environment="test", log_level="WARNING", **extra))


def _follows(item: Item, prior: Item | None) -> bool:
    if prior is None:
        return item.ordinal == 1
    return item.ordinal == prior.ordinal + 1 and item.source_url == prior.source_url


def verify(items: Sequence[Item], policy: Policy, parser) -> tuple[list[Item], list[Held], list[dict[str, Any]]]:
    """Admit or hold each item. Returns (admitted, held, skipped duplicates); never raises per item."""
    from dask.knowledge.document import SourceDocument
    from dask.knowledge.indexing import NoChunksError, parse_and_chunk

    admitted: list[Item] = []
    held: list[Held] = []
    duplicates: list[dict[str, Any]] = []
    first_by_hash: dict[str, Item] = {}
    last: dict[str, Item] = {}
    for item in sorted(items, key=lambda i: (i.source_key, i.ordinal)):
        scope = policy.scope_for(item.source_url)

        def hold(reason: str, detail: str = "") -> None:
            held.append(Held(item.source_key, item.ordinal, reason, detail, scope.scope_id if scope else None))

        if scope is None:
            hold(NO_SCOPE_POLICY, f"no collection-policy scope matches {item.source_url}"); continue
        if item.kind not in scope.covers:
            hold(NOT_COVERED, f"scope {scope.scope_id} does not cover {item.kind}"); continue
        parent = item.provenance.get("parent_page")
        excluded = item.source_key if item.source_key in scope.excluded_sources else parent
        if excluded in scope.excluded_sources:
            hold(PROTECTED_EXPRESSION, scope.excluded_sources[excluded]); continue
        if not item.source_ok:
            hold(SOURCE_UNVERIFIED, "the page did not identify itself as the requested menu, or the stored bytes differ"); continue
        prior = last.get(item.source_key)
        if not _follows(item, prior):
            hold(VERSION_GAP, "missing direct predecessor or changed source URL"); continue
        if hashlib.sha256(item.data).hexdigest() != item.sha256:
            hold(INTEGRITY_FAILED, "stored bytes do not match their recorded sha256"); continue
        document = SourceDocument(item.document_id, item.source_type, item.title,
                                  item.attachment_name or f"{item.source_key}.txt", item.data, item.source_url)
        try:
            parsed, chunks = parse_and_chunk(parser, document)
        except NoChunksError as exc:
            hold(NO_CHUNKS, str(exc)); continue
        except Exception as exc:  # DocumentParseError carries a code; a missing tool is also a verdict here, never a crash
            hold(PARSE_FAILED, f"{getattr(exc, 'code', type(exc).__name__)}: {str(exc)[:200]}"); continue
        if kinds := dp.pii_kinds(item.title, parsed.text):
            hold(PII_SUSPECTED, "kinds: " + ", ".join(f"{k}={n}" for k, n in sorted(kinds.items()))); continue
        twin = first_by_hash.get(item.sha256)
        if twin is not None and twin.source_key != item.source_key:
            duplicates.append({"source_key": item.source_key, "version": item.ordinal, "duplicate_of": twin.label})
            continue
        first_by_hash.setdefault(item.sha256, item)
        item.provenance.update(scope_id=scope.scope_id, chunk_count=len(chunks))
        last[item.source_key] = item
        admitted.append(item)
    return admitted, held, duplicates


# --------------------------------------------------------------------------- manifest

def build_records(admitted: Sequence[Item]) -> list[dict[str, Any]]:
    """Manifest records. `published_at` and `target_academic_year` stay null: no evidence for them was collected.

    `supersedes` links a version to the verified adjacent version of the same source (same URL / same file
    name on the same page): the same source's own earlier snapshot, never another source.
    """
    records: list[dict[str, Any]] = []
    previous: dict[str, Item] = {}
    for item in sorted(admitted, key=lambda i: (i.topic, i.ordinal)):
        prior = previous.get(item.source_key)
        if not _follows(item, prior):
            raise ValueError(f"{item.label}: no verified direct predecessor")
        suffix = ".txt" if item.source_type == "TXT" else Path(item.attachment_name or "").suffix.lower()
        records.append({
            "document_id": item.document_id, "topic_slug": item.topic, "title": item.title,
            "source_type": item.source_type, "source_url": item.source_url,
            "source_attachment_name": item.attachment_name, "published_at": item.published_at,
            "target_academic_year": None, "local_path": f"raw/dsmhs-site/{item.document_id}{suffix}",
            "sha256": item.sha256, "size_bytes": len(item.data), "supersedes": prior.document_id if prior else None,
        })
        previous[item.source_key] = item
    return records


def write_package(directory: Path, records: Sequence[dict[str, Any]], admitted: Sequence[Item], policy: Policy) -> None:
    by_id = {i.document_id: i for i in admitted}
    for record in records:
        target = directory / record["local_path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(by_id[record["document_id"]].data)
    (directory / "manifest.jsonl").write_text(
        "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records), encoding="utf-8")
    provenance = [{"document_id": r["document_id"], "source_key": by_id[r["document_id"]].source_key,
                   "version": by_id[r["document_id"]].ordinal, "policy_sha256": policy.sha256,
                   "supersedes_basis": None if r["supersedes"] is None else "same_source_earlier_version",
                   **by_id[r["document_id"]].provenance} for r in records]
    (directory / "pipeline-provenance.jsonl").write_text(
        "".join(json.dumps(p, ensure_ascii=False, sort_keys=True) + "\n" for p in provenance), encoding="utf-8")


def validate_package(directory: Path) -> list[str]:
    from dask.composition_root.corpus_package import validate_corpus_package

    return [f"corpus_tools: {e}" for e in corpus_tools.validate(directory)] + \
           [f"corpus_package: {e}" for e in validate_corpus_package(directory)]


# --------------------------------------------------------------------------- embedding cache

class EmbeddingCache:
    """Append-only `chunk text → vector` store for one embedder identity. Torn trailing lines are ignored."""

    def __init__(self, directory: Path, identity: str) -> None:
        self.identity = identity
        self.path = Path(directory) / f"{hashlib.sha256(identity.encode()).hexdigest()[:16]}.jsonl"
        self.vectors: dict[str, list[float]] = {}
        if self.path.is_file():
            for line in self.path.read_text(encoding="utf-8").splitlines():
                try:
                    row = json.loads(line)
                    self.vectors[row["k"]] = row["v"]
                except (ValueError, KeyError):
                    continue

    def key(self, text: str) -> str:
        return hashlib.sha256(f"{self.identity}\0{text}".encode("utf-8")).hexdigest()

    def put(self, rows: dict[str, list[float]]) -> None:
        if not rows:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as stream:
            for k, v in rows.items():
                stream.write(json.dumps({"k": k, "v": v}) + "\n")
            stream.flush(); os.fsync(stream.fileno())
        self.vectors.update(rows)


class CachingEmbedding:
    """`EmbeddingPort` that asks the wrapped embedder only for chunk texts it has not embedded before."""

    def __init__(self, inner, cache: EmbeddingCache) -> None:
        self._inner, self._cache = inner, cache
        self.hits = self.misses = 0

    def __getattr__(self, name: str):  # dimension etc. of the wrapped embedder
        return getattr(self._inner, name)

    def embed_documents(self, texts: Sequence[str]):
        keys = [self._cache.key(t) for t in texts]
        missing = {k: t for k, t in zip(keys, texts) if k not in self._cache.vectors}
        if missing:
            computed = self._inner.embed_documents(list(missing.values()))  # a failure here writes nothing
            self._cache.put({k: [float(x) for x in v] for k, v in zip(missing, computed)})
        self.misses += len(missing)
        self.hits += len(keys) - len(missing)
        return [self._cache.vectors[k] for k in keys]

    def embed_query(self, text: str):
        return self._inner.embed_query(text)


class TestHashEmbedding:
    """Deterministic bag-of-hashed-tokens embedder. **Test only**: it proves the pipeline wiring, not retrieval quality."""

    __test__ = False
    dimension = 256
    identity = "test-hash-256-v1 (NOT a retrieval model)"

    def _vector(self, text: str) -> list[float]:
        counts = [0.0] * self.dimension
        for token in text.split():
            counts[hashlib.sha256(token.encode("utf-8")).digest()[0]] += 1.0
        if not any(counts):
            counts[0] = 1.0
        return counts

    def embed_documents(self, texts: Sequence[str]):
        return [self._vector(t) for t in texts]

    def embed_query(self, text: str):
        return self._vector(text)


FROZEN_DTYPE = "float32"  # the dtype the frozen embedding protocol fixes (FrozenEmbeddingCandidate.dtype, adapter `load`)
DTYPES = (FROZEN_DTYPE, "bfloat16")


def _identity(candidate, dtype: str) -> str:
    """The cache identity: every field of the frozen candidate (model, revision, prefixes, pooling, dtype, …).

    A non-frozen dtype is written into the identity as such, so a bfloat16 vector can never be read back as a frozen-protocol one.
    """
    fields = dataclasses.asdict(candidate)
    if dtype != fields["dtype"]:
        fields.update(dtype=dtype, frozen_protocol_dtype=fields["dtype"], frozen_protocol_conformant=False)
    return json.dumps(fields, sort_keys=True, ensure_ascii=False)


def _frozen_candidate():
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import select_candidate

    settings = Settings(app_name="dsmhs-pipeline", environment="test", log_level="WARNING")
    return settings, select_candidate(settings)


def make_embedder(kind: str, dtype: str = FROZEN_DTYPE) -> tuple[Any, str]:
    """(embedder, identity). `frozen` loads the pinned Kanana candidate and fails clearly where torch is missing.

    `dtype=bfloat16` is a **deviation from the frozen protocol** for machines whose RAM cannot hold the fp32 weights
    (8.4 GB): same model and revision, weights loaded as bfloat16. The adapter is untouched; the load call is wrapped
    for the duration of the load only, and the identity (hence the cache) records the deviation.
    """
    if dtype not in DTYPES:
        raise ValueError(f"unknown dtype {dtype!r}; choose from {DTYPES}")
    if kind == "test-hash":
        if dtype != FROZEN_DTYPE:
            raise ValueError("--dtype applies to the frozen embedder only")
        embedder = TestHashEmbedding()
        return embedder, embedder.identity
    if kind == "frozen":
        from dask.composition_root.wiring import build_embedding

        settings, candidate = _frozen_candidate()
        identity = _identity(candidate, dtype)
        if dtype == FROZEN_DTYPE:
            return build_embedding(settings), identity
        import torch
        import transformers

        original = transformers.AutoModel.from_pretrained
        transformers.AutoModel.from_pretrained = classmethod(
            lambda cls, *a, **k: original(*a, **{**k, "dtype": getattr(torch, dtype)}))
        try:
            return build_embedding(settings), identity
        finally:
            transformers.AutoModel.from_pretrained = original
    raise ValueError(f"unknown embedder {kind!r}")


def embedder_identity(kind: str, dtype: str = FROZEN_DTYPE) -> str:
    """The identity alone, without loading a model (used by dry-run)."""
    if dtype not in DTYPES:
        raise ValueError(f"unknown dtype {dtype!r}; choose from {DTYPES}")
    if kind == "test-hash":
        return TestHashEmbedding.identity
    return _identity(_frozen_candidate()[1], dtype)


# --------------------------------------------------------------------------- test index and probes

@dataclass
class IndexReport:
    documents_served: int
    documents_superseded: int
    chunks: int
    embedded_new: int
    embedded_cached: int
    searchable: int
    unreachable: list[str]
    superseded_in_index: list[str]
    probes: list[dict[str, Any]]
    queries: list[dict[str, Any]]


def _context(text: str):
    from dask.ai.query import ContextUsage, ContextUsageReason, QueryContext

    return QueryContext(text, ContextUsage(False, False, ContextUsageReason.NO_CONTEXT))


def _citation(evidence) -> dict[str, Any]:
    """The external citation of one retrieved chunk, built by the production projection."""
    from dask.api.v1.mappers import to_citation_response
    from dask.application.assistant_result import _source

    return to_citation_response(_source(evidence)).model_dump()


def build_test_index(manifest: Path, embedder, cache: EmbeddingCache, *, pdftotext: str | None = None,
                     hwp_python: str | None = None, queries: Sequence[str] = (), top_k: int = 5) -> IndexReport:
    """The production start-up load (`load_corpus` active-only → `bootstrap_index`) into a fresh in-memory index."""
    from dask.composition_root.bootstrap import bootstrap_index, load_corpus
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import build_document_registry, build_stack
    from dask.knowledge.indexing import parse_and_chunk

    extra = {k: v for k, v in (("pdftotext_path", pdftotext), ("hwp_python_path", hwp_python)) if v}
    settings = Settings(app_name="dsmhs-pipeline", environment="test", log_level="WARNING", **extra)
    corpus = load_corpus(manifest, active_only=True)
    caching = CachingEmbedding(embedder, cache)
    stack = build_stack(settings, embedding=caching)
    registry = build_document_registry(stack.search_index)
    indexed = bootstrap_index(parser=stack.parser, embedding=stack.embedding, search_index=stack.search_index,
                              documents=corpus.served, registry=registry, sparse_index=stack.sparse_index)
    in_index = set(stack.search_index.document_ids)
    probes, unreachable = [], []
    for document in corpus.served:  # a document must be found by a sentence of its own text
        _, chunks = parse_and_chunk(stack.parser, document)
        probe = " ".join(chunks[0].content.split())[:80]
        result = stack.retrieval.retrieve(_context(probe), top_k=top_k)
        rank = next((n for n, e in enumerate(result.evidence, 1) if e.document_id == document.document_id), None)
        probes.append({"document_id": document.document_id, "probe": probe, "rank": rank})
        if rank is None:
            unreachable.append(document.document_id)
    answers = []
    for query in queries:
        result = stack.retrieval.retrieve(_context(query), top_k=top_k)
        answers.append({"query": query, "evidence": [
            {"document_id": e.document_id, "score": e.retrieval_score, "citation": _citation(e)} for e in result.evidence]})
    return IndexReport(len(corpus.served), len(corpus.inactive), sum(r.chunk_count for r in indexed), caching.misses,
                       caching.hits, len(probes) - len(unreachable), unreachable,
                       sorted(in_index - {d.document_id for d in corpus.served}),
                       probes, answers)


# --------------------------------------------------------------------------- run

@dataclass
class RunReport:
    dry_run: bool
    policy_sha256: str
    scopes: list[dict[str, Any]]
    items: int
    admitted: list[str]
    held: list[Held]
    duplicates: list[dict[str, Any]]
    validation_errors: list[str]
    chunks_total: int = 0
    chunks_cached: int = 0
    index: IndexReport | None = None
    package: str | None = None
    status: str = "OK"
    note: str = ""


def _chunk_texts(admitted: Sequence[Item], parser) -> list[str]:
    from dask.knowledge.document import SourceDocument
    from dask.knowledge.indexing import parse_and_chunk

    out: list[str] = []
    for item in admitted:
        _, chunks = parse_and_chunk(parser, SourceDocument(item.document_id, item.source_type, item.title,
                                                           item.attachment_name or f"{item.source_key}.txt", item.data))
        out += [c.content for c in chunks]
    return out


def _atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def run(store: ds.PageStore, state: Path, policy: Policy, *, embedder_kind: str, dry_run: bool, dtype: str = FROZEN_DTYPE,
        queries: Sequence[str] = (), pdftotext: str | None = None, hwp_python: str | None = None, top_k: int = 5) -> RunReport:
    parser = _parser(pdftotext, hwp_python)
    items, held = intake(store)
    admitted, rejected, duplicates = verify(items, policy, parser)
    held += rejected
    report = RunReport(dry_run, policy.sha256,
                       [{"scope_id": s.scope_id, "covers": sorted(s.covers), "excluded": len(s.excluded_sources)} for s in policy.scopes],
                       len(items), [i.document_id for i in admitted], held, duplicates, [])
    if not admitted:
        report.status, report.note = "NOTHING_ADMITTED", "no document passed verification; no package was built or replaced"
        return _finish(state, report)
    records = build_records(admitted)
    identity = embedder_identity(embedder_kind, dtype)
    cache = EmbeddingCache(state / "embeddings", identity)
    texts = _chunk_texts(admitted, parser)
    report.chunks_total = len(texts)
    report.chunks_cached = sum(1 for t in texts if cache.key(t) in cache.vectors)
    staging = Path(tempfile.mkdtemp(prefix="package-", dir=None if dry_run else _ensure(state)))
    try:
        write_package(staging, records, admitted, policy)
        report.validation_errors = validate_package(staging)
        if report.validation_errors:
            report.status, report.note = "VALIDATION_FAILED", "candidate package refused; the previous candidate is untouched"
            return _finish(state, report)
        if dry_run:
            report.note = "dry-run: nothing written to the state directory, no embedding, no network"
            return _finish(state, report)
        embedder, _ = make_embedder(embedder_kind, dtype)
        try:
            report.index = build_test_index(staging / "manifest.jsonl", embedder, cache, pdftotext=pdftotext,
                                            hwp_python=hwp_python, queries=queries, top_k=top_k)
        except Exception as exc:  # the index is rebuilt from scratch every time, so a failure leaves the last candidate as it was
            report.status, report.note = "INDEX_FAILED", f"{type(exc).__name__}: {str(exc)[:300]}; the previous candidate is untouched"
            return _finish(state, report)
        if report.index.unreachable or report.index.superseded_in_index:
            report.status, report.note = "INDEX_CHECK_FAILED", "a served document is not retrievable or a superseded one is indexed"
            return _finish(state, report)
        report.package = str(_swap(state, staging))
        return _finish(state, report)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def _ensure(state: Path) -> Path:
    state.mkdir(parents=True, exist_ok=True)
    return state


def _swap(state: Path, staging: Path) -> Path:
    """staging → candidate/, previous candidate → candidate.prev/. Replace is two renames; a crash between them leaves prev."""
    target, previous = state / "candidate", state / "candidate.prev"
    ready = state / "candidate.next"
    shutil.rmtree(ready, ignore_errors=True)
    shutil.copytree(staging, ready)
    if target.exists():
        shutil.rmtree(previous, ignore_errors=True)
        os.replace(target, previous)
    os.replace(ready, target)
    return target


def _finish(state: Path, report: RunReport) -> RunReport:
    if report.dry_run:
        return report
    _ensure(state)
    rows = [dataclasses.asdict(h) for h in report.held]
    _atomic_json(state / "quarantine.json", {"at": _now(), "policy_sha256": report.policy_sha256, "held": rows})
    with (state / "runs.jsonl").open("a", encoding="utf-8") as stream:
        summary = {"at": _now(), "status": report.status, "policy_sha256": report.policy_sha256, "items": report.items,
                   "admitted": len(report.admitted), "held": len(report.held), "duplicates": len(report.duplicates),
                   "chunks_total": report.chunks_total, "chunks_cached_before": report.chunks_cached,
                   "embedded_new": report.index.embedded_new if report.index else 0}
        stream.write(json.dumps(summary, ensure_ascii=False) + "\n"); stream.flush(); os.fsync(stream.fileno())
    return report


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------- promote (explicit, never part of `run`)

def promote(state: Path, target: Path, *, apply: bool) -> list[str]:
    """Copy the verified candidate to `target`, keeping the previous target as `<target>.prev`. Dry unless `apply`."""
    candidate = state / "candidate"
    if not (candidate / "manifest.jsonl").is_file():
        raise ValueError(f"no verified candidate in {state}; run the pipeline first")
    if errors := validate_package(candidate):
        raise ValueError("the candidate no longer validates: " + "; ".join(errors))
    # Pre-clearance candidates can still pass both corpus validators.
    provenance = candidate / "pipeline-provenance.jsonl"
    if not provenance.is_file():
        raise ValueError("missing pipeline provenance; rebuild the candidate")
    rows = [json.loads(line) for line in provenance.read_text(encoding="utf-8").splitlines()]
    records = [json.loads(line) for line in (candidate / "manifest.jsonl").read_text(encoding="utf-8").splitlines()]
    if [r["document_id"] for r in rows] != [r["document_id"] for r in records]:
        raise ValueError("candidate provenance does not match manifest")
    for record, row in zip(records, rows, strict=True):
        if record["source_type"] == "TXT" and not re.fullmatch(r"[0-9a-f]{64}", row.get("terms_clearance_sha256", "")):
            raise ValueError("missing terms clearance; rebuild the candidate")
    plan = [f"candidate: {candidate}", f"target:    {target}", f"previous target kept as: {target}.prev" if target.exists() else "target does not exist yet"]
    if not apply:
        return plan + ["dry: nothing changed (pass --apply to promote)"]
    staging = target.with_name(target.name + ".next")
    shutil.rmtree(staging, ignore_errors=True)
    shutil.copytree(candidate, staging)
    if target.exists():
        shutil.rmtree(target.with_name(target.name + ".prev"), ignore_errors=True)
        os.replace(target, target.with_name(target.name + ".prev"))
    os.replace(staging, target)
    return plan + ["promoted"]


# --------------------------------------------------------------------------- command line

def render(report: RunReport) -> list[str]:
    lines = [f"mode: {'DRY-RUN' if report.dry_run else 'RUN'}   status: {report.status}   policy_sha256: {report.policy_sha256[:12]}"]
    lines += [f"scope {s['scope_id']}: covers={','.join(s['covers'])} excluded_sources={s['excluded']}" for s in report.scopes]
    lines.append(f"items={report.items}  admitted={len(report.admitted)}  held={len(report.held)}  duplicates_skipped={len(report.duplicates)}")
    reasons: dict[str, int] = {}
    for h in report.held:
        reasons[h.reason] = reasons.get(h.reason, 0) + 1
    lines += [f"  held {reason}: {count}" for reason, count in sorted(reasons.items())]
    for h in report.held:
        lines.append(f"    - {h.source_key}{'' if h.version is None else f' v{h.version}'}  {h.reason}  {h.detail}".rstrip())
    lines.append(f"chunks={report.chunks_total}  already_embedded={report.chunks_cached}  to_embed={report.chunks_total - report.chunks_cached}")
    if report.index:
        i = report.index
        lines.append(f"index: served={i.documents_served} superseded_not_served={i.documents_superseded} chunks={i.chunks} "
                     f"embedded_new={i.embedded_new} embedded_cached={i.embedded_cached} searchable={i.searchable}/{i.documents_served}")
        for q in i.queries:
            lines.append(f"  query: {q['query']}")
            for e in q["evidence"]:
                c = e["citation"]
                lines.append(f"    {e['document_id']}  score={e['score']:.3f}  [{c['source_type']}] {c['title']} / {c['source_name']}  {c['source_uri']}")
    lines += [f"validation: {e}" for e in report.validation_errors]
    if report.package:
        lines.append(f"candidate package: {report.package}")
    if report.note:
        lines.append(f"note: {report.note}")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Automated document pipeline (collect → … → test index). Never touches the operating index.")
    sub = parser.add_subparsers(dest="command", required=True)
    runner = sub.add_parser("run", help="verify, build the candidate package, embed and check a test index")
    runner.add_argument("--store", required=True, type=Path, help="static-page store written by dsmhs_site")
    runner.add_argument("--state", required=True, type=Path, help="pipeline state: candidate/, embeddings/, quarantine.json")
    runner.add_argument("--policy", type=Path, default=DEFAULT_POLICY)
    runner.add_argument("--embedder", required=True, choices=["test-hash", "frozen"],
                        help="test-hash is for wiring checks only; frozen needs torch/transformers and the pinned model")
    runner.add_argument("--dry-run", action="store_true", help="no network, no state writes, no embedding: report what would happen")
    runner.add_argument("--collect", action="store_true", help="first collect ALLOWED pages (network; robots.txt, 3 s interval enforced)")
    runner.add_argument("--limit", type=int, default=0, help="with --collect: most pages to request (default: all ALLOWED)")
    runner.add_argument("--query", action="append", default=[], help="a question to run against the test index (repeatable)")
    runner.add_argument("--top-k", type=int, default=5)
    runner.add_argument("--dtype", choices=DTYPES, default=FROZEN_DTYPE,
                     help="frozen embedder weights: float32 is the frozen protocol; bfloat16 is a recorded deviation for low-RAM machines (cache identity differs)")
    runner.add_argument("--pdftotext")
    runner.add_argument("--hwp-python")
    runner.add_argument("--json", type=Path, help="also write the report here")
    checker = sub.add_parser("index-check", help="build a test index from any validated corpus package and probe it (no state written except the embedding cache)")
    checker.add_argument("--manifest", required=True, type=Path, help="the package's manifest.jsonl")
    checker.add_argument("--state", required=True, type=Path, help="holds the embedding cache")
    checker.add_argument("--embedder", required=True, choices=["test-hash", "frozen"])
    checker.add_argument("--query", action="append", default=[])
    checker.add_argument("--top-k", type=int, default=5)
    checker.add_argument("--dtype", choices=DTYPES, default=FROZEN_DTYPE,
                     help="frozen embedder weights: float32 is the frozen protocol; bfloat16 is a recorded deviation for low-RAM machines (cache identity differs)")
    checker.add_argument("--pdftotext")
    checker.add_argument("--hwp-python")
    promoter = sub.add_parser("promote", help="copy the verified candidate to a target directory (explicit; dry unless --apply)")
    promoter.add_argument("--state", required=True, type=Path)
    promoter.add_argument("--target", required=True, type=Path)
    promoter.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "promote":
            print("\n".join(promote(args.state, args.target, apply=args.apply))); return 0
        if args.command == "index-check":
            embedder, identity = make_embedder(args.embedder, args.dtype)  # may raise: handled below
            index = build_test_index(args.manifest, embedder, EmbeddingCache(args.state / "embeddings", identity), pdftotext=args.pdftotext,
                                     hwp_python=args.hwp_python, queries=args.query, top_k=args.top_k)
            report = RunReport(False, "-", [], index.documents_served, [p["document_id"] for p in index.probes], [], [], [], index.chunks, index.embedded_cached, index)
            print("\n".join(render(report))); return 0 if not index.unreachable and not index.superseded_in_index else 1
        policy = load_policy(args.policy)
        store = ds.PageStore(args.store)
        if args.collect and args.dry_run:
            raise ValueError("--collect needs the network; it cannot be combined with --dry-run")
        if args.collect:
            discovery = store.load_discovery()
            entries = ds.select(discovery, limit=args.limit or len(discovery["entries"]), menus=None)
            fetcher, count = ds._fetcher(store)
            outcomes = ds.collect_pages(store, fetcher, entries)
            ds.write_run(store, outcomes, count[0])
            print(f"collected: {len(outcomes)} page(s), {count[0]} request(s)")
        report = run(store, args.state, policy, embedder_kind=args.embedder, dry_run=args.dry_run, dtype=args.dtype, queries=args.query,
                     pdftotext=args.pdftotext, hwp_python=args.hwp_python, top_k=args.top_k)
    except (PolicyError, dp.StoreError, dc.CollectError, dc.CorpusError, ValueError, OSError, ImportError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr); return 1
    except Exception as exc:  # e.g. SystemFailure when the pinned embedding runtime is not installed: a clear exit, no partial state
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr); return 1
    print("\n".join(render(report)))
    if args.json:
        _atomic_json(args.json, dataclasses.asdict(report))
    return 0 if report.status in {"OK", "NOTHING_ADMITTED"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
