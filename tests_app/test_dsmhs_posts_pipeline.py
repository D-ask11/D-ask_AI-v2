"""M7 HTML posts end to end: fixture page → store → export → corpus package → TXT parser → C0 chunks.

No network (scripted transport) and no change to the parser, chunker or validators: the exported
snapshot must pass the application's own corpus-package validator, be selected (or superseded)
by the existing active-selection policy, and parse with `TxtParser` exactly as the dormitory TXT does.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest

from dask.composition_root.corpus_package import read_manifest, select_active, validate_corpus_package
from dask.infrastructure.parsing.composite import CompositeDocumentParser
from dask.infrastructure.parsing.hwpx import HwpxParser
from dask.infrastructure.parsing.txt import TxtParser
from dask.knowledge.chunking import chunk_document
from dask.knowledge.document import SourceDocument
from scripts import corpus_tools
from scripts import doc_crawler as dc
from scripts import dsmhs_board as db
from scripts import dsmhs_posts as dp

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests/fixtures/dsmhs"
HOST = "https://dsmhs.djsch.kr"
KEY = "dsmhs-54793-9100004"
ROBOTS_ALLOW_ALL = b"User-agent: *\nDisallow:\n"  # a fixture site: the real one disallows /boardCnts/


class Server:
    def __init__(self, routes: dict[str, bytes]) -> None:
        self.routes, self.calls = routes, []

    def __call__(self, url: str, headers: dict[str, str]) -> dc.Response:
        self.calls.append(url)
        body = self.routes.get(url)
        return dc.Response(200, {}, body) if body is not None else dc.Response(404, {}, b"")


def collect(store: dp.PostStore, view: bytes) -> Server:
    server = Server({HOST + "/robots.txt": ROBOTS_ALLOW_ALL,
                     db.list_url("54793", "0201"): (FIX / "list_body.html").read_bytes(),
                     db.view_url("54793", "9100004", "0201", school="dsmhs"): view,
                     db.view_url("54793", "9100001", "0201", school="dsmhs"): (FIX / "view.html").read_bytes()})
    fetcher = dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None)
    dp.collect_posts(store, fetcher, board_id="54793", max_posts=10)
    return server


def add_to_package(package: Path, out: Path, document_id: str, supersedes: str | None) -> dict:
    [proposal] = [json.loads(line) for line in (out / "proposals.jsonl").read_text().splitlines()]
    local = proposal["manifest_record"]["local_path"]
    (package / local).parent.mkdir(parents=True, exist_ok=True)
    (package / local).write_bytes((out / local).read_bytes())
    record = {**proposal["manifest_record"], "document_id": document_id, "topic_slug": "dormitory-life",
              "target_academic_year": 2026, "supersedes": supersedes}
    with (package / "manifest.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, ensure_ascii=False) + "\n")
    return record


def test_fixture_to_chunks_through_the_unchanged_txt_parser(tmp_path: Path) -> None:
    store = dp.PostStore(tmp_path / "store")
    server = collect(store, (FIX / "view_body.html").read_bytes())
    # this post has no attachments; only 9100001's PDF/HWP were requested (404 here, so nothing stored)
    assert {u.split("fileSeq=")[1] for u in server.calls if "fileDown" in u} == {"aaa111", "bbb222"}
    assert store.load_attachments(KEY) is None and store.crawl.load()["entries"] == {}
    store.approve(KEY, 1)
    store.export(tmp_path / "out")
    package = tmp_path / "pkg"
    record = add_to_package(package, tmp_path / "out", "dormitory-life-2026-winter", None)

    assert corpus_tools.validate(package) == []
    numbered, errors = read_manifest(package)
    assert errors == [] and validate_corpus_package(package) == []
    assert select_active(numbered).active_ids == ("dormitory-life-2026-winter",)

    content = (package / record["local_path"]).read_bytes()
    parsed = TxtParser().parse(SourceDocument(document_id=record["document_id"], source_type="TXT",
                                              title=record["title"], source_name=record["title"],
                                              content=content, source_uri=record["source_url"]))
    assert parsed.text == content.decode("utf-8").rstrip("\n")  # the normalized body, line for line
    assert "구분 | 일시 | 비고" in parsed.text.split("\n")
    assert "김**" not in parsed.text and "조회수" not in parsed.text
    chunks = chunk_document(parsed)
    assert chunks and "".join(c.content for c in chunks) == parsed.text


def test_a_body_and_its_attachment_become_two_records_parsed_by_their_own_parsers(tmp_path: Path) -> None:
    """The body (TXT) and an HWPX attachment of one post: separate records, existing parsers, no conversion.

    PDF and HWP attachments take the same path through `P0CompatibleParser`, which needs
    `pdftotext` / `pyhwp`; neither is installed here, so this uses HWPX (standard library).
    """
    from tests_app.test_hwpx_parser import package as hwpx_package, section_xml, text_para

    hwpx = hwpx_package([section_xml(text_para("겨울방학 기숙사 입사 신청서"), text_para("제출 기한: 12월 19일"))])
    view = db.view_url("54793", "9100004", "0201", school="dsmhs")
    file_url = HOST + "/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=h1"
    page = (FIX / "view_body.html").read_text().replace(
        "</article>", f"<div class='fieldBox'><dl><dd><a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=h1'>"
                      f"입사 신청서.hwpx</a></dd></dl></div></article>")
    server = Server({HOST + "/robots.txt": ROBOTS_ALLOW_ALL, db.list_url("54793", "0201"): (FIX / "list_body.html").read_bytes(),
                     view: page.encode(), file_url: hwpx})
    store = dp.PostStore(tmp_path / "store")
    dp.collect_posts(store, dc.Fetcher(server, dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None),
                     board_id="54793", max_posts=1)
    store.approve(KEY, 1)
    [review] = store.review_attachments(dp.production_parse("pdftotext", None))  # HWPX needs no external tool
    assert review["result"] == dp.SCAN_CLEAR
    store.approve_attachment(KEY, "입사 신청서.hwpx")
    proposals = sorted(store.export(tmp_path / "out")["proposals"], key=lambda p: p["provenance"]["kind"])
    assert [p["provenance"]["kind"] for p in proposals] == ["attachment", "html_body"]

    package = tmp_path / "pkg"
    records = []
    for proposal, (doc, topic) in zip(proposals, (("dormitory-form-2026-winter", "dormitory-form"),
                                                  ("dormitory-notice-2026-winter", "dormitory-notice"))):
        local = proposal["manifest_record"]["local_path"]
        (package / local).parent.mkdir(parents=True, exist_ok=True)
        (package / local).write_bytes((tmp_path / "out" / local).read_bytes())
        records.append({**proposal["manifest_record"], "document_id": doc, "topic_slug": topic,
                        "target_academic_year": 2026, "supersedes": None})
    (package / "manifest.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records))
    assert corpus_tools.validate(package) == [] and validate_corpus_package(package) == []
    numbered, _ = read_manifest(package)
    assert set(select_active(numbered).active_ids) == {"dormitory-form-2026-winter", "dormitory-notice-2026-winter"}

    parser = CompositeDocumentParser([HwpxParser(), TxtParser()])
    texts = {}
    for record in records:
        parsed = parser.parse(SourceDocument(document_id=record["document_id"], source_type=record["source_type"],
                                             title=record["title"], source_name=record["source_attachment_name"] or record["title"],
                                             content=(package / record["local_path"]).read_bytes()))
        assert chunk_document(parsed)
        texts[record["source_type"]] = parsed.text
    assert "제출 기한: 12월 19일" in texts["HWPX"] and "제출 기한" not in texts["TXT"]  # the body never holds file content
    assert "구분 | 일시 | 비고" in texts["TXT"]


PILOT_RAW = ROOT / "evaluation/corpus/pilot-v0.1/raw"
PDF_SAMPLE = PILOT_RAW / "2026학년도 연간 학사일정(2026.03.12).pdf"
HWP_SAMPLE = PILOT_RAW / "2026학년도 1학기 방과후학교 수강료 납부 안내(가정통신문).hwp"
# pdftotext 22.02.0: a host binary, or scripts/pdftotext-22.02/pdftotext (Docker) via DASK_PDFTOTEXT.
PDFTOTEXT = os.environ.get("DASK_PDFTOTEXT", "pdftotext")


def test_all_four_formats_from_post_to_chunks(tmp_path: Path) -> None:
    """Body (TXT) + PDF + HWP + HWPX attachments of one post: collect → download → SHA-256/versions →
    production parse → personal-data review → approval → manifest → both validators → active → chunks.

    PDF/HWP use real official files kept in the git-ignored pilot `raw/` and the pinned tools; the
    test skips (it does not pass) when one is missing.
    """
    from tests_app.test_hwpx_parser import package as hwpx_package, section_xml, text_para

    if not (PDF_SAMPLE.is_file() and HWP_SAMPLE.is_file()):
        pytest.skip("pilot raw PDF/HWP samples are not present")
    if why := dp.check_parser_tools({"PDF", "HWP"}, PDFTOTEXT, None):
        pytest.skip(why)
    files = {"p1": ("2026학년도 연간 학사일정.pdf", PDF_SAMPLE.read_bytes()),
             "w1": ("수강료 납부 안내.hwp", HWP_SAMPLE.read_bytes()),
             "h1": ("입사 신청서.hwpx", hwpx_package([section_xml(text_para("입사 신청서"), text_para("제출 기한: 12월 19일"))]))}
    links = "".join(f"<a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq={seq}'>{name}</a>" for seq, (name, _) in files.items())
    page = (FIX / "view_body.html").read_text().replace(
        "</article>", f"<div class='fieldBox'><dl><dd>{links}</dd></dl></div></article>")
    routes = {HOST + "/robots.txt": ROBOTS_ALLOW_ALL, db.list_url("54793", "0201"): (FIX / "list_body.html").read_bytes(),
              db.view_url("54793", "9100004", "0201", school="dsmhs"): page.encode()}
    routes.update({HOST + f"/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq={seq}": data for seq, (_, data) in files.items()})
    store = dp.PostStore(tmp_path / "store")
    fetcher = lambda: dc.Fetcher(Server(routes), dc.Throttle(0, sleep=lambda s: None), sleep=lambda s: None)
    [outcome] = dp.collect_posts(store, fetcher(), board_id="54793", max_posts=1)
    assert outcome.status == dp.NEW and sorted(a["result"] for a in outcome.attachments) == [dp.NEW] * 3
    entries = store.crawl.load()["entries"]
    for name, data in files.values():  # byte-preserved, typed, hashed
        entry = entries[f"9100004/{name}"]
        assert (store.crawl.root / entry["local_path"]).read_bytes() == data
        assert entry["sha256"] == hashlib.sha256(data).hexdigest()
    assert {e["source_type"] for e in entries.values()} == {"PDF", "HWP", "HWPX"}

    parse = dp.production_parse(PDFTOTEXT, None)
    results = {r["attachment"]: r for r in store.review_attachments(parse)}
    assert set(results) == {name for name, _ in files.values()}
    for name, result in results.items():
        assert result["result"] in (dp.SCAN_CLEAR, dp.SCAN_PII), (name, result)
        note = "사람이 원문을 확인함" if result["result"] == dp.SCAN_PII else None
        store.approve_attachment(KEY, name, manual_note=note)
    store.approve(KEY, 1)
    proposals = store.export(tmp_path / "out")["proposals"]
    assert sorted(p["manifest_record"]["source_type"] for p in proposals) == ["HWP", "HWPX", "PDF", "TXT"]

    package = tmp_path / "pkg"
    records = []
    for index, proposal in enumerate(sorted(proposals, key=lambda p: p["manifest_record"]["local_path"])):
        local = proposal["manifest_record"]["local_path"]
        (package / local).parent.mkdir(parents=True, exist_ok=True)
        (package / local).write_bytes((tmp_path / "out" / local).read_bytes())
        records.append({**proposal["manifest_record"], "document_id": f"dormitory-notice-2026-winter-{index}",
                        "topic_slug": "dormitory-notice", "target_academic_year": 2026, "supersedes": None})
    (package / "manifest.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records))
    # one topic: the body and the three attachments are co-published (spec §8.3)
    assert corpus_tools.validate(package) == [] and validate_corpus_package(package) == []
    numbered, _ = read_manifest(package)
    assert len(select_active(numbered).active_ids) == 4

    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import build_parser
    parser = build_parser(load_settings({"DASK_PDFTOTEXT_PATH": PDFTOTEXT}))
    for record in records:
        parsed = parser.parse(SourceDocument(document_id=record["document_id"], source_type=record["source_type"],
                                             title=record["title"], source_name=record["source_attachment_name"] or record["title"],
                                             content=(package / record["local_path"]).read_bytes()))
        chunks = chunk_document(parsed)
        assert chunks and all(c.document_id == record["document_id"] for c in chunks), record["source_type"]


def test_a_saved_post_with_all_four_formats_reaches_chunks_offline(tmp_path: Path, monkeypatch) -> None:
    """`ingest-saved` (a person's saved page + downloaded files) through the same review, approval,
    manifest, validators and production parser/chunker as collected posts. No socket is opened."""
    import socket
    from tests_app.test_hwpx_parser import package as hwpx_package, section_xml, text_para

    if not (PDF_SAMPLE.is_file() and HWP_SAMPLE.is_file()):
        pytest.skip("pilot raw PDF/HWP samples are not present")
    if why := dp.check_parser_tools({"PDF", "HWP"}, PDFTOTEXT, None):
        pytest.skip(why)
    files = {"2026학년도 연간 학사일정.pdf": PDF_SAMPLE.read_bytes(), "수강료 납부 안내.hwp": HWP_SAMPLE.read_bytes(),
             "입사 신청서.hwpx": hwpx_package([section_xml(text_para("입사 신청서"))])}
    links = "".join(f"<a href='/boardCnts/fileDown.do?m=0201&s=dsmhs&fileSeq=f{i}'>{name}</a>" for i, name in enumerate(files))
    folder = tmp_path / "inbox" / "9100004"
    (folder / "attachments").mkdir(parents=True)
    (folder / "source.json").write_text(json.dumps({"board_id": "54793", "post_id": "9100004"}))
    (folder / "page.html").write_text((FIX / "view_body.html").read_text().replace(
        "</article>", f"<div class='fieldBox'><dl><dd>{links}</dd></dl></div></article>"))
    for name, data in files.items():
        (folder / "attachments" / name).write_bytes(data)

    store = dp.PostStore(tmp_path / "store")
    with monkeypatch.context() as patch:  # registration itself must not touch the network
        patch.setattr(socket.socket, "connect", lambda *a, **k: pytest.fail("network request during ingest"))
        outcome = dp.ingest_saved(store, folder)
    assert outcome.status == dp.NEW and sorted(a["result"] for a in outcome.attachments) == [dp.NEW] * 3
    for result in store.review_attachments(dp.production_parse(PDFTOTEXT, None)):
        note = "사람이 원문을 확인함" if result["result"] == dp.SCAN_PII else None
        store.approve_attachment(KEY, result["attachment"], manual_note=note)
    store.approve(KEY, 1)
    proposals = store.export(tmp_path / "out")["proposals"]
    assert {p["provenance"]["acquisition"] for p in proposals} == {"manual"}
    assert sorted(p["manifest_record"]["source_type"] for p in proposals) == ["HWP", "HWPX", "PDF", "TXT"]

    package = tmp_path / "pkg"
    records = []
    for index, proposal in enumerate(proposals):
        local = proposal["manifest_record"]["local_path"]
        (package / local).parent.mkdir(parents=True, exist_ok=True)
        (package / local).write_bytes((tmp_path / "out" / local).read_bytes())
        records.append({**proposal["manifest_record"], "document_id": f"dormitory-notice-2026-winter-{index}",
                        "topic_slug": "dormitory-notice", "target_academic_year": 2026, "supersedes": None})
    (package / "manifest.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in records))
    assert corpus_tools.validate(package) == [] and validate_corpus_package(package) == []

    from dask.composition_root.config import load_settings
    from dask.composition_root.wiring import build_parser
    parser = build_parser(load_settings({"DASK_PDFTOTEXT_PATH": PDFTOTEXT}))
    for record in records:
        parsed = parser.parse(SourceDocument(document_id=record["document_id"], source_type=record["source_type"],
                                             title=record["title"], source_name=record["source_attachment_name"] or record["title"],
                                             content=(package / record["local_path"]).read_bytes()))
        assert chunk_document(parsed), record["source_type"]


def test_an_approved_change_supersedes_the_served_version_only_once_it_is_in_the_package(tmp_path: Path) -> None:
    store = dp.PostStore(tmp_path / "store")
    collect(store, (FIX / "view_body.html").read_bytes())
    store.approve(KEY, 1)
    store.export(tmp_path / "out1")
    package = tmp_path / "pkg"
    add_to_package(package, tmp_path / "out1", "dormitory-life-2026-winter", None)

    collect(store, (FIX / "view_body.html").read_bytes().replace("16:00".encode(), "17:00".encode()))
    assert store.load_post(KEY)["latest_version"] == 2
    store.export(tmp_path / "out-before-approval")  # still v1: the package and its active document are untouched
    numbered, _ = read_manifest(package)
    assert select_active(numbered).active_ids == ("dormitory-life-2026-winter",)

    store.approve(KEY, 2)
    store.export(tmp_path / "out2")
    add_to_package(package, tmp_path / "out2", "dormitory-life-2026-winter-r2", "dormitory-life-2026-winter")
    assert corpus_tools.validate(package) == [] and validate_corpus_package(package) == []
    numbered, _ = read_manifest(package)
    selection = select_active(numbered)
    assert selection.active_ids == ("dormitory-life-2026-winter-r2",)
    assert dict(selection.superseded_by) == {"dormitory-life-2026-winter": "dormitory-life-2026-winter-r2"}
