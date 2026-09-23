"""The `academic-calendar` shared-chunk tie — regression on real corpus data.

ADR-001 §5.1 records a known limitation of the pilot corpus:
`academic-calendar-2026-0409` and `-0618` share 16 of their 19 chunks
byte-for-byte, so a query matching a shared chunk produces an **exact**
document-score tie. retrieval-benchmark-plan §3.1.1 resolves that tie by
`document_id` Unicode lexical ascending, which puts the *older* revision first.

That behaviour is frozen, semantically non-neutral, and easy to break by
accident — a store that returned rows in insertion order, or an aggregation
that preferred the last maximum, would silently reorder these two documents.
This test pins it against the real frozen C0 chunks, with a content-determined
stand-in encoder so it needs no model: any embedding that maps identical text
to identical vectors reproduces the tie exactly as the real one does.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex
from tests_app import m1_baseline

OLDER = "academic-calendar-2026-0409"
NEWER = "academic-calendar-2026-0618"
DIMENSION = 64


@dataclass(frozen=True)
class FrozenChunk:
    chunk_id: str
    document_id: str
    content: str


def content_vector(text: str) -> list[float]:
    """Identical text in, identical vector out — nothing else is claimed."""
    counts = [0.0] * DIMENSION
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    for offset in range(0, len(digest), 2):
        counts[digest[offset] % DIMENSION] += 1.0 + digest[offset + 1] / 255.0
    if not any(counts):
        counts[0] = 1.0
    return counts


def calendar_chunks() -> list[dict]:
    return [
        c
        for c in m1_baseline.load_c0_chunks()
        if c["document_id"] in (OLDER, NEWER)
    ]


def test_the_two_revisions_still_share_sixteen_byte_identical_chunks() -> None:
    chunks = calendar_chunks()
    older = {c["raw_text"] for c in chunks if c["document_id"] == OLDER}
    newer = {c["raw_text"] for c in chunks if c["document_id"] == NEWER}
    assert len(older) == len(newer) == 19
    # The figure ADR-001 §5.1 records. If this ever changes, the tie analysis
    # in that section no longer describes the corpus.
    assert len(older & newer) == 16


def test_a_shared_chunk_produces_an_exact_tie_resolved_lexically() -> None:
    chunks = calendar_chunks()
    index = InMemoryExactSearchIndex()
    index.index(
        [FrozenChunk(c["chunk_id"], c["document_id"], c["raw_text"]) for c in chunks],
        [content_vector(c["raw_text"]) for c in chunks],
        [
            {
                "source": SourceRef(
                    source_type="PDF",
                    title=c["document_id"],
                    source_name=f"{c['document_id']}.pdf",
                ),
                "source_location": PageLocation(
                    page=c["boundary_identity"],
                    span=CharSpan(c["char_start"], c["char_end"]),
                ),
            }
            for c in chunks
        ],
    )
    index.mark_ready()

    shared = sorted(
        {c["raw_text"] for c in chunks if c["document_id"] == OLDER}
        & {c["raw_text"] for c in chunks if c["document_id"] == NEWER}
    )
    ties = 0
    for text in shared:
        results = index.search(content_vector(text), top_k=2)
        assert [r.document_id for r in results] == [OLDER, NEWER]
        # Exact equality, not approximate: the same vector scores identically.
        assert results[0].retrieval_score == results[1].retrieval_score
        ties += 1
    assert ties == 16


def test_the_tie_rule_decides_which_revision_survives_the_k_boundary() -> None:
    chunks = calendar_chunks()
    index = InMemoryExactSearchIndex()
    index.index(
        [FrozenChunk(c["chunk_id"], c["document_id"], c["raw_text"]) for c in chunks],
        [content_vector(c["raw_text"]) for c in chunks],
        [
            {
                "source": SourceRef(source_type="PDF", title="문서 X", source_name="x.pdf"),
                "source_location": PageLocation(page=1, span=CharSpan(0, 1)),
            }
            for c in chunks
        ],
    )
    index.mark_ready()
    shared = sorted(
        {c["raw_text"] for c in chunks if c["document_id"] == OLDER}
        & {c["raw_text"] for c in chunks if c["document_id"] == NEWER}
    )
    # At K=1 the lexical rule keeps the older revision and drops the newer one.
    # This is the non-neutral consequence §3.1.1 warns about; it is recorded,
    # not corrected, because correcting it here would be an unowned retrieval
    # policy change.
    for text in shared:
        assert [r.document_id for r in index.search(content_vector(text), top_k=1)] == [OLDER]
