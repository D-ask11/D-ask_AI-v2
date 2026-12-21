"""M7 static pages end to end: synthetic page → store → approve → export → corpus package → validators → TXT parser → chunks.

Nothing here touches the network, and nothing changes the parser, chunker or validators' rules: the
exported static-page snapshot is a plain `TXT` record (`source_attachment_name: null`) that the
application's own validator, active selection and `TxtParser` already handle. The pages are synthetic
(`tests/test_dsmhs_site.static_page`); no real school page or HTML is read.

The compatibility tests pin what the TXT-definition extension (ADR-013 Updated 2026-12-15, corpus-manifest-spec
§4.1) must not change: PDF/HWP/HWPX/post-body TXT records, the null-attachment-name rule, M7 and the
existing manifests.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from dask.composition_root.bootstrap import _source_name
from dask.composition_root.corpus_package import read_manifest, select_active, validate_corpus_package
from dask.infrastructure.parsing.txt import TxtParser
from dask.knowledge.chunking import chunk_document
from dask.knowledge.document import SourceDocument
from scripts import corpus_tools
from scripts import doc_crawler as dc
from scripts import dsmhs_site as ds
from tests.test_dsmhs_site import CLEARANCE, HOST, SCHOOL_ROBOTS, FakeServer, ok, static_page, url

ROOT = Path(__file__).resolve().parents[1]
BODY = ("<h3>교직원 현황</h3><table><caption>구분, 인원의 정보를 포함한 표입니다.</caption>"
        "<tr><th>구분</th><th>인원</th></tr><tr><td>교장</td><td>1</td></tr></table>"
        "<p>대덕소프트웨어마이스터고등학교는 소프트웨어 분야 전문 인재를 기르는 학교입니다.</p>")


def collect(store: ds.PageStore, menu: str, title: str, body: str = BODY, parent: str | None = None) -> ds.PageOutcome:
    link = ds.canonical_url(url("/sub/info.do", menu))
    page = static_page(title=title, menu=menu, body=body, parent=parent, location=title)
    fetcher = dc.Fetcher(FakeServer({HOST + "/robots.txt": [ok(SCHOOL_ROBOTS)], link: [ok(page)]}),
                         dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None)
    entry = {"url": link, "labels": [title], "sources": [], "page_key": ds.page_key(menu), "status": ds.ALLOWED, "reason": ""}
    return ds.collect_pages(store, fetcher, [entry])[0]


def add_to_package(package: Path, out: Path, proposal: dict, **human) -> dict:
    local = proposal["manifest_record"]["local_path"]
    (package / local).parent.mkdir(parents=True, exist_ok=True)
    (package / local).write_bytes((out / local).read_bytes())
    record = {**proposal["manifest_record"], "target_academic_year": None, "supersedes": None, **human}
    with (package / "manifest.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record


def both_validators(package: Path) -> tuple[list[str], list[str]]:
    return corpus_tools.validate(package), validate_corpus_package(package)


def test_static_page_to_chunks_through_the_unchanged_txt_parser(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    assert collect(store, "0102", "학교현황").status == ds.NEW
    store.approve_page("dsmhs-page-0102", 1, CLEARANCE)
    [proposal] = store.export(tmp_path / "out")["proposals"]
    package = tmp_path / "pkg"
    record = add_to_package(package, tmp_path / "out", proposal, document_id="school-status-page", topic_slug="school-status")

    assert both_validators(package) == ([], [])
    numbered, errors = read_manifest(package)
    assert errors == [] and select_active(numbered).active_ids == ("school-status-page",)
    assert record["published_at"] is None and record["target_academic_year"] is None  # nothing was invented
    assert _source_name(record) == "학교현황"  # the citation names the page by its own title, not a made-up file name

    content = (package / record["local_path"]).read_bytes()
    parsed = TxtParser().parse(SourceDocument(document_id=record["document_id"], source_type="TXT", title=record["title"],
                                              source_name=_source_name(record), content=content, source_uri=record["source_url"]))
    assert parsed.text == content.decode("utf-8").rstrip("\n")
    assert "구분 | 인원" in parsed.text.split("\n") and "교장 | 1" in parsed.text.split("\n")
    for chrome in ("메뉴 전체 항목", "머리말", "푸터", "인쇄", "정보를 포함한 표입니다"):
        assert chrome not in parsed.text
    chunks = chunk_document(parsed)
    assert chunks and "".join(c.content for c in chunks) == parsed.text
    # the original HTML is kept, outside raw/ and outside the manifest
    assert (tmp_path / "out" / proposal["provenance"]["source_html"]["path"]).is_file()
    assert not list((package / "raw").rglob("*.html"))  # M10: the HTML is never an unregistered raw file


def test_different_static_pages_need_different_topics_and_one_pages_versions_need_supersedes(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    collect(store, "030203", "교육과정", parent="030201")
    collect(store, "030303", "교육과정", body=BODY.replace("교장", "교감"), parent="030301")  # same title, another department
    for key in ("dsmhs-page-030203", "dsmhs-page-030303"):
        store.approve_page(key, 1, CLEARANCE)
    proposals = store.export(tmp_path / "out")["proposals"]

    same_topic = tmp_path / "same-topic"
    for number, proposal in enumerate(proposals):
        add_to_package(same_topic, tmp_path / "out", proposal, document_id=f"department-curriculum-{number}", topic_slug="department-curriculum")
    for errors in both_validators(same_topic):  # M7: null dates and years cannot tell two pages of one topic apart
        assert errors and all("temporally" in e for e in errors)

    own_topics = tmp_path / "own-topics"
    for proposal, topic in zip(proposals, ("curriculum-software", "curriculum-embedded")):
        add_to_package(own_topics, tmp_path / "out", proposal, document_id=f"{topic}-page", topic_slug=topic)
    assert both_validators(own_topics) == ([], [])

    # a re-collected, changed page: the new snapshot is a new record that directly supersedes the old one
    collect(store, "030203", "교육과정", body=BODY.replace("교장", "교감 및 교장"), parent="030201")
    store.approve_page("dsmhs-page-030203", 2, CLEARANCE)
    [new] = [p for p in store.export(tmp_path / "out2")["proposals"] if p["provenance"]["page_key"] == "dsmhs-page-030203"]
    assert new["manifest_record"]["source_url"] == proposals[0]["manifest_record"]["source_url"]
    versions = tmp_path / "versions"
    add_to_package(versions, tmp_path / "out", proposals[0], document_id="curriculum-software-v1", topic_slug="curriculum-software")
    add_to_package(versions, tmp_path / "out2", new, document_id="curriculum-software-v2", topic_slug="curriculum-software",
                   supersedes="curriculum-software-v1")
    assert both_validators(versions) == ([], [])
    numbered, _ = read_manifest(versions)
    assert select_active(numbered).active_ids == ("curriculum-software-v2",)  # the old snapshot is no longer served


def test_existing_record_kinds_and_rules_are_unchanged(tmp_path: Path) -> None:
    """A post-body TXT, a static-page TXT and the null-name rule for other types, in one package, in both validators."""
    store = ds.PageStore(tmp_path / "store")
    collect(store, "0102", "학교현황")
    store.approve_page("dsmhs-page-0102", 1, CLEARANCE)
    [proposal] = store.export(tmp_path / "out")["proposals"]
    package = tmp_path / "pkg"
    add_to_package(package, tmp_path / "out", proposal, document_id="school-status-page", topic_slug="school-status")
    post = b"\xea\xb8\xb0\xec\x88\x99\xec\x82\xac \xec\x95\x88\xeb\x82\xb4 \xea\xb2\x8c\xec\x8b\x9c\xea\xb8\x80 \xeb\xb3\xb8\xeb\xac\xb8\n"
    (package / "raw").mkdir(exist_ok=True)
    (package / "raw/post.txt").write_bytes(post)
    post_record = {"document_id": "dormitory-notice-2026", "topic_slug": "dormitory-notice", "title": "기숙사 안내",
                   "source_type": "TXT", "source_url": "https://dsmhs.djsch.kr/boardCnts/view.do?m=0201&boardID=54793&boardSeq=1&action=view",
                   "source_attachment_name": None, "published_at": "2026-11-20", "target_academic_year": 2026,
                   "local_path": "raw/post.txt", "sha256": hashlib.sha256(post).hexdigest(), "size_bytes": len(post), "supersedes": None}
    with (package / "manifest.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(post_record, ensure_ascii=False) + "\n")
    assert both_validators(package) == ([], [])
    numbered, _ = read_manifest(package)
    assert set(select_active(numbered).active_ids) == {"school-status-page", "dormitory-notice-2026"}

    # the null-name rule is still "TXT only": PDF, HWP and HWPX never get a null attachment name
    for source_type in ("PDF", "HWP", "HWPX", "HTML"):
        bad = tmp_path / f"null-{source_type}"
        bad.mkdir()
        (bad / "raw").mkdir()
        (bad / "raw/f.bin").write_bytes(post)
        record = {**post_record, "source_type": source_type, "local_path": "raw/f.bin"}
        (bad / "manifest.jsonl").write_text(json.dumps(record, ensure_ascii=False) + "\n", encoding="utf-8")
        assert any("source_attachment_name may be null only for a TXT" in e for e in corpus_tools.validate(bad)), source_type
        assert any("source_attachment_name may be null only for a TXT" in e for e in validate_corpus_package(bad)), source_type


@pytest.mark.parametrize("corpus", ["pilot-v0.1", "school-v1"])
def test_committed_manifests_validate_unchanged(corpus: str) -> None:
    """The committed manifests (no static-page record in them) pass both validators' record checks as before."""
    package = ROOT / "evaluation/corpus" / corpus
    if not (package / "manifest.jsonl").is_file():
        pytest.skip(f"{corpus} is not present")
    structural = lambda errors: [e for e in errors if "missing raw source" not in e and "unregistered raw source" not in e]
    assert structural(corpus_tools.validate(package, require_files=False)) == []
