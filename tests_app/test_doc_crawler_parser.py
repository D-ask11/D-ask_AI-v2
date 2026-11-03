"""A collected attachment must be readable by the production parser, unchanged.

`scripts.doc_crawler` stores the original bytes and a `source_type`; this test hands a
stored blob to the same adapters `build_parser` composes (P0-compatible PDF/HWP, HWPX)
as a `SourceDocument`, with no conversion step in between. It uses real official files,
which are git-ignored: point `DASK_CRAWLER_SAMPLE_DIR` at a directory holding them, or
leave school-v1 `raw/` fetched. Without the file (or the tool) a test skips; nothing is
downloaded here.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from dask.infrastructure.parsing.hwpx import HwpxParser
from dask.infrastructure.parsing.p0_compatible import P0CompatibleParser
from dask.knowledge.document import SourceDocument
from scripts.doc_crawler import NEW, UNCHANGED, CrawlStore

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIRS = [Path(p) for p in [os.environ.get("DASK_CRAWLER_SAMPLE_DIR", "")] if p] + [
    ROOT / "evaluation/corpus/school-v1/raw"
]


def sample(name: str) -> Path:
    for directory in SAMPLE_DIRS:
        found = next(iter(directory.rglob(name)), None) if directory.is_dir() else None
        if found is not None:
            return found
    pytest.skip(f"sample file is not present: {name}")


def collect_and_parse(tmp_path: Path, path: Path, parser) -> str:
    store = CrawlStore(tmp_path / "store")
    data = path.read_bytes()
    first = store.record(post_id="9000001", source_url="https://school.example/post", attachment_name=path.name,
                         published_at="2026-01-01", data=data)
    assert first.status == NEW
    assert store.record(post_id="9000001", source_url="https://school.example/post", attachment_name=path.name,
                        published_at="2026-01-01", data=data).status == UNCHANGED
    entry = store.load()["entries"][first.key]
    stored = (store.root / entry["local_path"]).read_bytes()
    assert stored == data  # byte-preserved
    parsed = parser.parse(SourceDocument(document_id="crawl-9000001", source_type=entry["source_type"],
                                         title=path.stem, source_name=path.name, content=stored))
    assert parsed.source_type == entry["source_type"] and parsed.boundaries
    return parsed.text


@pytest.mark.skipif(shutil.which("pdftotext") is None, reason="pdftotext is not installed")
def test_collected_pdf_is_parsed_by_the_production_parser(tmp_path: Path) -> None:
    text = collect_and_parse(tmp_path, sample("2026학년도 연간 학사일정.pdf"), P0CompatibleParser())
    assert text.strip()


def test_collected_hwpx_is_parsed_by_the_production_parser(tmp_path: Path) -> None:
    text = collect_and_parse(tmp_path, sample("2026 2학기 학점이수 인정기준*.hwpx"), HwpxParser())
    assert text.strip()
