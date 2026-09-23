"""Concurrent indexing and search — NFR-P03.

NFR-P03 forbids designing for a single request at a time. The in-memory index
is shared mutable state, so the risk is not throughput but *torn reads*: a
searcher observing new entry metadata against the previous generation's vector
matrix would return an evidence item whose content and score came from
different chunks — a traceability failure that no amount of retrying reveals.

These tests do not measure latency (that is NFR-P02's benchmark). They check
that a concurrent reader always observes one whole generation. Tearing shows up
two ways and both are asserted: a row-count mismatch between entries and
vectors raises inside the scan, and a subtler mix would surface as an evidence
item whose content does not belong to the chunk that was scored. Verified to
fail against a deliberately non-atomic variant of this index.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass

import pytest

from dask.ai.retrieval.evidence import SourceRef
from dask.ai.retrieval.locations import CharSpan, PageLocation
from dask.errors import SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

DIMENSION = 8


@dataclass(frozen=True)
class FakeChunk:
    chunk_id: str
    document_id: str
    content: str


def metadata() -> dict:
    return {
        "source": SourceRef(source_type="PDF", title="문서 D", source_name="d.pdf"),
        "source_location": PageLocation(page=1, span=CharSpan(0, 1)),
    }


def vector_for(index: int) -> list[float]:
    row = [0.01] * DIMENSION
    row[index % DIMENSION] = 1.0
    return row


def test_a_concurrent_searcher_never_observes_a_torn_generation() -> None:
    index = InMemoryExactSearchIndex()
    index.index([FakeChunk("c-000", "doc-000", "content of c-000")], [vector_for(0)], [metadata()])
    index.mark_ready()

    stop = threading.Event()
    failures: list[BaseException] = []
    torn: list[str] = []

    def writer() -> None:
        try:
            for i in range(1, 120):
                index.index(
                    [FakeChunk(f"c-{i:03d}", f"doc-{i:03d}", f"content of c-{i:03d}")],
                    [vector_for(i)],
                    [metadata()],
                )
        except BaseException as exc:  # noqa: BLE001 - surfaced to the test
            failures.append(exc)
        finally:
            stop.set()

    def reader() -> None:
        try:
            while not stop.is_set():
                for item in index.search(vector_for(3), top_k=5):
                    # Entry and vector come from the same generation only if
                    # the content still matches the chunk that was scored.
                    if item.content != f"content of {item.chunk_id}":
                        torn.append(item.chunk_id)
        except BaseException as exc:  # noqa: BLE001 - surfaced to the test
            failures.append(exc)

    threads = [threading.Thread(target=writer)] + [
        threading.Thread(target=reader) for _ in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not failures, f"concurrent access raised {failures[:3]}"
    assert not torn, f"observed torn generations for {torn[:5]}"
    assert len(index) == 120


def test_concurrent_writers_do_not_lose_each_others_documents() -> None:
    index = InMemoryExactSearchIndex()
    failures: list[BaseException] = []

    def writer(worker: int) -> None:
        try:
            for i in range(20):
                index.index(
                    [FakeChunk(f"c-{worker}-{i:02d}", f"doc-{worker}-{i:02d}", "text")],
                    [vector_for(i)],
                    [metadata()],
                )
        except BaseException as exc:  # noqa: BLE001 - surfaced to the test
            failures.append(exc)

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not failures, f"concurrent indexing raised {failures[:3]}"
    # No lost update: every writer's rows survived.
    assert len(index) == 80
    assert len(index.document_ids) == 80


def test_a_rejected_concurrent_batch_does_not_corrupt_the_index() -> None:
    index = InMemoryExactSearchIndex()
    index.index([FakeChunk("c-1", "doc-1", "text")], [vector_for(1)], [metadata()])
    index.mark_ready()
    failures: list[BaseException] = []

    def bad_writer() -> None:
        for _ in range(50):
            with pytest.raises(SystemFailure):
                # Repeat registration of doc-1 is refused every time.
                index.index([FakeChunk("c-x", "doc-1", "t")], [vector_for(2)], [metadata()])

    def good_writer() -> None:
        try:
            for i in range(50):
                index.index(
                    [FakeChunk(f"c-ok-{i:02d}", f"doc-ok-{i:02d}", "t")],
                    [vector_for(i)],
                    [metadata()],
                )
        except BaseException as exc:  # noqa: BLE001 - surfaced to the test
            failures.append(exc)

    threads = [threading.Thread(target=bad_writer), threading.Thread(target=good_writer)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not failures
    assert len(index) == 51
    assert index.search(vector_for(1), top_k=5)
