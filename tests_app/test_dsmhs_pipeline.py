"""Automated pipeline: policy gate → verify/quarantine → manifest → embedding cache → test index → citation.

Synthetic pages only (the `tests.test_dsmhs_site` builders); no network, no real school page, no model:
the embedder is the test-only hash embedder, and the tests say what that does and does not show.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts import dsmhs_pipeline as pl
from scripts import dsmhs_site as ds
from scripts import doc_crawler as dc
from tests.test_dsmhs_site import CLEARANCE
from tests_app.test_dsmhs_site_pipeline import BODY, collect

ROOT = Path(__file__).resolve().parents[1]
PAGE_URL = "https://dsmhs.djsch.kr/sub/info.do?m=0102&s=dsmhs"


def write_policy(path: Path, *, covers=("page_body", "page_attachment"), prefixes=("/sub/",), excluded=None) -> Path:
    path.write_text(json.dumps({"schema": 1, "scopes": [{
        "scope_id": "test-scope", "host": "dsmhs.djsch.kr", "path_prefixes": list(prefixes), "covers": list(covers),
        "excluded_sources": excluded or {}}]}), encoding="utf-8")
    return path


def approve(store, menu, version=1):
    store.approve_page(ds.page_key(menu), version, CLEARANCE)


def two_pages(store: ds.PageStore) -> None:
    collect(store, "0102", "학교현황", BODY)
    collect(store, "0301", "공통교육과정", "<p>공통교육과정은 모든 학과 학생이 이수하는 교과로 국어 수학 영어 사회 과학 과목으로 구성됩니다.</p>")
    approve(store, "0102")
    approve(store, "0301")


def run(tmp_path: Path, store: ds.PageStore, policy: Path, **kw) -> pl.RunReport:
    return pl.run(store, tmp_path / "state", pl.load_policy(policy), embedder_kind="test-hash", dry_run=kw.pop("dry_run", False), **kw)


# ------------------------------------------------------------------ policy and quarantine

def test_the_shipped_policy_loads_and_claims_no_permission() -> None:
    policy = pl.load_policy(pl.DEFAULT_POLICY)
    assert policy.scopes and set(policy.scopes[0].excluded_sources) == {"dsmhs-page-0109", "dsmhs-page-0801"}
    assert "granted_by" not in pl.DEFAULT_POLICY.read_text(encoding="utf-8")  # no permission is asserted anywhere


@pytest.mark.parametrize("scope", [
    {"scope_id": "s", "host": "h", "path_prefixes": ["no-slash"], "covers": ["page_body"]},
    {"scope_id": "s", "host": "h", "path_prefixes": ["/a/"], "covers": ["everything"]},
    {"scope_id": "s", "host": "h", "path_prefixes": ["/a/"], "covers": ["page_body"], "excluded_sources": {"k": ""}},
    {"scope_id": "s", "host": "h"},
])
def test_a_malformed_scope_is_refused(tmp_path: Path, scope) -> None:
    path = tmp_path / "p.json"
    path.write_text(json.dumps({"schema": 1, "scopes": [scope]}), encoding="utf-8")
    with pytest.raises(pl.PolicyError):
        pl.load_policy(path)


def test_an_excluded_source_is_held_and_the_rest_is_admitted(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json", excluded={"dsmhs-page-0301": "authored prose"}))
    assert report.admitted == ["dsmhs-page-0102-v1"]
    assert [(h.source_key, h.reason, h.detail) for h in report.held] == [("dsmhs-page-0301", pl.PROTECTED_EXPRESSION, "authored prose")]


@pytest.mark.parametrize("policy_kwargs, reason", [
    ({"covers": ("page_attachment",)}, pl.NOT_COVERED),
    ({"prefixes": ("/elsewhere/",)}, pl.NO_SCOPE_POLICY),
])
def test_a_document_outside_the_scope_is_quarantined_with_its_reason(tmp_path: Path, policy_kwargs, reason) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json", **policy_kwargs))
    assert report.status == "NOTHING_ADMITTED" and not report.admitted
    assert {h.reason for h in report.held} == {reason}
    assert not (tmp_path / "state" / "candidate").exists()  # nothing built, nothing to promote
    quarantine = json.loads((tmp_path / "state" / "quarantine.json").read_text())
    assert [h["reason"] for h in quarantine["held"]] == [reason, reason]


def test_a_page_the_crawler_refused_is_listed_not_forgotten(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    outcome = collect(store, "0102", "학교현황", "<p>짧음</p>")  # under the text floor: EMPTY_BODY, never stored
    assert outcome.status == ds.EMPTY_BODY
    ds.write_run(store, [outcome], 1)  # the crawler's own run record is what the pipeline reads
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"))
    assert [(h.source_key, h.reason) for h in report.held] == [("dsmhs-page-0102", pl.NOT_STORED)]


def test_pii_and_unparsable_documents_are_held(tmp_path: Path) -> None:
    policy = pl.load_policy(write_policy(tmp_path / "p.json"))
    parser = pl._parser(None, None)

    def item(name: str, source_type: str, data: bytes, title: str = "제목") -> pl.Item:
        return pl.Item(name, "page_body", 1, source_type, title, PAGE_URL, None, None, data, hashlib.sha256(data).hexdigest(), name)

    pii = item("dsmhs-page-0001", "TXT", "담당자 연락처는 010-1234-5678 입니다. 문의는 학교로 해 주세요.".encode())
    broken = item("dsmhs-page-0002", "HWPX", b"this is not a zip archive")
    clean = item("dsmhs-page-0003", "TXT", "공개 안내문입니다. 학교 소개 내용을 담고 있는 충분히 긴 본문입니다.".encode())
    admitted, held, _ = pl.verify([pii, broken, clean], policy, parser)
    assert [i.source_key for i in admitted] == ["dsmhs-page-0003"]
    assert {h.source_key: h.reason for h in held} == {"dsmhs-page-0001": pl.PII_SUSPECTED, "dsmhs-page-0002": pl.PARSE_FAILED}


def test_the_same_text_on_two_pages_is_indexed_once(tmp_path: Path) -> None:
    policy = pl.load_policy(write_policy(tmp_path / "p.json"))
    data = "같은 내용을 가진 두 개의 안내 페이지입니다. 한 번만 색인되어야 합니다.".encode()
    twins = [pl.Item(k, "page_body", 1, "TXT", "안내", PAGE_URL, None, None, data, hashlib.sha256(data).hexdigest(), k)
             for k in ("dsmhs-page-0001", "dsmhs-page-0002")]
    admitted, held, duplicates = pl.verify(twins, policy, pl._parser(None, None))
    assert [i.source_key for i in admitted] == ["dsmhs-page-0001"] and not held
    assert duplicates == [{"source_key": "dsmhs-page-0002", "version": 1, "duplicate_of": "dsmhs-page-0001 v1"}]


# ------------------------------------------------------------------ manifest

def test_the_generated_package_passes_both_validators_and_invents_nothing(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"))
    assert report.status == "OK", report.note
    package = tmp_path / "state" / "candidate"
    assert pl.validate_package(package) == []
    records = [json.loads(line) for line in (package / "manifest.jsonl").read_text(encoding="utf-8").splitlines()]
    assert [r["document_id"] for r in records] == ["dsmhs-page-0102-v1", "dsmhs-page-0301-v1"]
    for r in records:
        assert r["source_type"] == "TXT" and r["source_attachment_name"] is None
        assert r["published_at"] is None and r["target_academic_year"] is None and r["supersedes"] is None
    provenance = [json.loads(line) for line in (package / "pipeline-provenance.jsonl").read_text(encoding="utf-8").splitlines()]
    assert all(p["policy_sha256"] == report.policy_sha256 and p["raw_html_sha256"] for p in provenance)


def test_a_dry_run_changes_nothing_and_needs_no_model(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"), dry_run=True)
    assert report.status == "OK" and report.dry_run and report.index is None
    assert len(report.admitted) == 2 and report.chunks_total >= 2 and report.chunks_cached == 0
    assert not (tmp_path / "state").exists()


# ------------------------------------------------------------------ embed, index, citation

def test_documents_are_searchable_and_cite_their_source(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"), queries=["공통교육과정은 모든 학과 학생이 이수하는 교과로"])  # the test embedder matches whole tokens only
    assert report.index.searchable == report.index.documents_served == 2 and not report.index.unreachable
    top = report.index.queries[0]["evidence"][0]
    assert top["document_id"] == "dsmhs-page-0301-v1"
    citation = top["citation"]
    assert citation["source_type"] == "TXT" and citation["title"] == "공통교육과정"
    assert citation["source_uri"].startswith("https://dsmhs.djsch.kr/sub/info.do?m=0301")
    assert citation["location"] is None and "공통교육과정" in citation["excerpt"]


def test_an_unchanged_rerun_embeds_nothing_and_a_changed_page_embeds_only_itself(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    policy = write_policy(tmp_path / "p.json")
    first = run(tmp_path, store, policy)
    assert first.index.embedded_new == first.index.chunks > 0 and first.index.embedded_cached == 0

    again = run(tmp_path, store, policy)
    assert again.index.embedded_new == 0 and again.index.embedded_cached == again.index.chunks

    collect(store, "0102", "학교현황", BODY.replace("교장</td><td>1", "교장</td><td>1</td></tr><tr><td>교감</td><td>2"))  # v2
    approve(store, "0102", 2)
    changed = run(tmp_path, store, policy)
    assert changed.status == "OK"
    assert 0 < changed.index.embedded_new < changed.index.chunks  # the new version only, not the unchanged page
    assert changed.index.embedded_cached > 0
    # the old version is retained in the package but not served: no duplicate in search
    assert changed.index.documents_served == 2 and changed.index.documents_superseded == 1
    records = [json.loads(l) for l in (tmp_path / "state" / "candidate" / "manifest.jsonl").read_text(encoding="utf-8").splitlines()]
    v2 = next(r for r in records if r["document_id"] == "dsmhs-page-0102-v2")
    assert v2["supersedes"] == "dsmhs-page-0102-v1"
    assert (tmp_path / "state" / "candidate.prev" / "manifest.jsonl").is_file()


def test_a_failed_embedding_keeps_the_previous_candidate(tmp_path: Path, monkeypatch) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    policy = write_policy(tmp_path / "p.json")
    assert run(tmp_path, store, policy).status == "OK"
    before = (tmp_path / "state" / "candidate" / "manifest.jsonl").read_bytes()

    collect(store, "0102", "학교현황", BODY + "<p>새로 추가된 안내 문장이 있어 본문이 달라졌습니다 확인하십시오.</p>")

    class Broken(pl.TestHashEmbedding):
        def embed_documents(self, texts):
            raise RuntimeError("embedding service unavailable")

    monkeypatch.setattr(pl, "make_embedder", lambda kind, dtype=pl.FROZEN_DTYPE: (Broken(), pl.TestHashEmbedding.identity))
    approve(store, "0102", 2)
    failed = run(tmp_path, store, policy)
    assert failed.status == "INDEX_FAILED" and "unavailable" in failed.note
    assert (tmp_path / "state" / "candidate" / "manifest.jsonl").read_bytes() == before
    assert not (tmp_path / "state" / "candidate.prev").exists()


# ------------------------------------------------------------------ cache

def test_the_cache_is_keyed_by_text_and_embedder_identity_and_survives_a_torn_line(tmp_path: Path) -> None:
    calls: list[list[str]] = []

    class Counting(pl.TestHashEmbedding):
        def embed_documents(self, texts):
            calls.append(list(texts)); return super().embed_documents(texts)

    cache = pl.EmbeddingCache(tmp_path, "id-a")
    embedding = pl.CachingEmbedding(Counting(), cache)
    first = embedding.embed_documents(["가 나 다", "라 마 바", "가 나 다"])
    assert calls == [["가 나 다", "라 마 바"]] and first[0] == first[2]
    with cache.path.open("a", encoding="utf-8") as stream:
        stream.write('{"k": "torn')  # crash mid-append
    reloaded = pl.CachingEmbedding(Counting(), pl.EmbeddingCache(tmp_path, "id-a"))
    reloaded.embed_documents(["가 나 다"])
    assert len(calls) == 1 and reloaded.hits == 1 and reloaded.misses == 0
    other = pl.CachingEmbedding(Counting(), pl.EmbeddingCache(tmp_path, "id-b"))  # another embedder never reuses vectors
    other.embed_documents(["가 나 다"])
    assert len(calls) == 2


# ------------------------------------------------------------------ attachments

def test_attachments_follow_the_same_gate(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    collect(store, "0102", "학교현황", BODY)
    approve(store, "0102")
    store.crawl.record(post_id="dsmhs-page-0102", source_url=PAGE_URL, attachment_name="안내.pdf", published_at=None,
                       data=b"%PDF-1.4 synthetic", attachment_url="https://dsmhs.djsch.kr/files/a.pdf")
    items, _ = pl.intake(store)
    assert sorted((i.kind, i.source_type) for i in items) == [("page_attachment", "PDF"), ("page_body", "TXT")]
    attachment = next(i for i in items if i.kind == "page_attachment")
    assert attachment.topic.startswith("dsmhs-page-0102-file-") and attachment.source_ok
    body_only = pl.load_policy(write_policy(tmp_path / "p.json", covers=("page_body",)))
    admitted, held, _ = pl.verify(items, body_only, pl._parser(None, None))
    assert [i.kind for i in admitted] == ["page_body"]
    assert [(h.source_key, h.reason) for h in held] == [("dsmhs-page-0102/안내.pdf", pl.NOT_COVERED)]


# ------------------------------------------------------------------ promote

def test_promote_is_dry_unless_applied_and_keeps_the_previous_target(tmp_path: Path) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    assert run(tmp_path, store, write_policy(tmp_path / "p.json")).status == "OK"
    target = tmp_path / "operating"
    target.mkdir()
    (target / "marker").write_text("old")
    pl.promote(tmp_path / "state", target, apply=False)
    assert (target / "marker").is_file() and not (target / "manifest.jsonl").exists()
    pl.promote(tmp_path / "state", target, apply=True)
    assert (target / "manifest.jsonl").is_file() and (tmp_path / "operating.prev" / "marker").read_text() == "old"
    with pytest.raises(ValueError):
        pl.promote(tmp_path / "empty-state", tmp_path / "x", apply=True)


# ------------------------------------------------------------------ command line

def test_the_command_line_runs_the_whole_pipeline_and_reports_it(tmp_path: Path, capsys) -> None:
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    policy = write_policy(tmp_path / "p.json")
    argv = ["run", "--store", str(tmp_path / "store"), "--state", str(tmp_path / "state"), "--policy", str(policy),
            "--embedder", "test-hash", "--query", "공통교육과정은 모든 학과 학생이 이수하는 교과로", "--json", str(tmp_path / "report.json")]
    assert pl.main(argv + ["--dry-run"]) == 0
    assert not (tmp_path / "state").exists()
    assert pl.main(argv) == 0
    out = capsys.readouterr().out
    assert "status: OK" in out and "searchable=2/2" in out and "[TXT] 공통교육과정" in out
    assert json.loads((tmp_path / "report.json").read_text())["status"] == "OK"
    assert pl.main(argv[:2] + [str(tmp_path / "store"), "--state", str(tmp_path / "s2"), "--policy", str(tmp_path / "missing.json"),
                               "--embedder", "test-hash"]) == 1  # a missing policy is an error, never "allow all"


def test_frozen_identity_records_the_whole_contract_and_a_bfloat16_run_can_never_pass_as_frozen(tmp_path: Path) -> None:
    from dask.composition_root.config import Settings
    from dask.composition_root.wiring import select_candidate

    candidate = select_candidate(Settings(app_name="t", environment="test", log_level="WARNING"))
    frozen = json.loads(pl.embedder_identity("frozen"))
    reduced = json.loads(pl.embedder_identity("frozen", "bfloat16"))
    # model, revision, dtype, prefix, pooling … are all part of the frozen identity, exactly as the contract states them
    assert frozen["model"] == candidate.model and frozen["revision"] == candidate.revision
    assert frozen["dtype"] == "float32" and frozen["pooling"] == candidate.pooling and frozen["query_prefix"] == candidate.query_prefix
    assert "frozen_protocol_conformant" not in frozen  # the default identity is unchanged: existing frozen caches stay valid
    # the bfloat16 identity: same model and revision, but dtype and the deviation are explicit
    assert (reduced["model"], reduced["revision"]) == (frozen["model"], frozen["revision"])
    assert reduced["dtype"] == "bfloat16" and reduced["frozen_protocol_dtype"] == "float32" and reduced["frozen_protocol_conformant"] is False
    # different identities → different cache files and different keys for the same text
    fp32, bf16 = pl.EmbeddingCache(tmp_path, json.dumps(frozen)), pl.EmbeddingCache(tmp_path, json.dumps(reduced))
    assert fp32.path != bf16.path and fp32.key("같은 문장") != bf16.key("같은 문장")
    bf16.put({bf16.key("같은 문장"): [0.1, 0.2]})
    assert fp32.key("같은 문장") not in pl.EmbeddingCache(tmp_path, json.dumps(frozen)).vectors


def test_dtype_is_validated_and_refused_for_the_test_embedder() -> None:
    with pytest.raises(ValueError, match="dtype"):
        pl.embedder_identity("frozen", "float16")
    with pytest.raises(ValueError, match="frozen embedder only"):
        pl.make_embedder("test-hash", "bfloat16")


def test_unapproved_snapshot_is_not_exported(tmp_path):
    store = ds.PageStore(tmp_path / "store")
    collect(store, "0102", "학교현황", BODY)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"))
    assert not report.admitted and report.held[0].reason == "TERMS_UNVERIFIED"
    assert not (tmp_path / "state/candidate").exists()


def test_missing_intermediate_approval_cannot_create_a_direct_edge(tmp_path):
    store = ds.PageStore(tmp_path / "store")
    for n in (1, 2, 3):
        collect(store, "0102", "학교현황", BODY + f"<p>변경 {n}</p>")
        if n != 2:
            approve(store, "0102", n)
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"))
    assert [(h.version, h.reason) for h in report.held] == [(2, "TERMS_UNVERIFIED"), (3, "VERSION_GAP")]
    assert report.admitted == ["dsmhs-page-0102-v1"]


def test_corrupt_original_html_prevents_admission(tmp_path):
    store = ds.PageStore(tmp_path / "store")
    collect(store, "0102", "학교현황", BODY)
    approve(store, "0102")
    _, meta = store.read_version(ds.page_key("0102"), 1)
    store.raw_path(meta["raw_sha256"]).write_bytes(b"corrupt fixture")
    report = run(tmp_path, store, write_policy(tmp_path / "p.json"))
    assert not report.admitted and report.held[0].reason == pl.INTEGRITY_FAILED


def test_promote_refuses_pre_clearance_candidate(tmp_path):
    store = ds.PageStore(tmp_path / "store")
    two_pages(store)
    assert run(tmp_path, store, write_policy(tmp_path / "p.json")).status == "OK"
    path = tmp_path / "state/candidate/pipeline-provenance.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    rows[0].pop("terms_clearance_sha256")
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    target = tmp_path / "operating"
    with pytest.raises(ValueError, match="terms clearance"):
        pl.promote(tmp_path / "state", target, apply=True)
    assert not target.exists()
