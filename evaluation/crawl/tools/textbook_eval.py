"""M7-13: does the 2026 textbook list work as evidence? Offline table, retrieval and citation checks.

Everything runs in memory with the production components (P0 parser, C0 chunker, the BM25 index, the
citation mapper). No index, database or network is touched, and the corpus policy is not changed: the
held document is read only to evaluate it. Dense retrieval is NOT run (no embedding model is cached
and none is downloaded).

    python -m evaluation.crawl.tools.textbook_eval --out evaluation/crawl/m7-final/textbook-eval.json

Ground truth (`FACTS`) was transcribed by eye from the rendered page of the official PDF, row by row,
not produced by the parser, so it can disagree with the parser's text. A fact is
(grade, department, subject, answer_tokens): `answer_tokens` are the distinctive pieces of the textbook
and publisher cell that must reach the reader.

Per query it reports
  document   rank of the textbook list among the active served documents (+ the list itself)
  chunk      rank of the first gold chunk among all chunks of those documents (one chunk = one candidate)
  rep        whether the chunk the production index returns for the document (best chunk) is gold
  linkable   gold chunk holds subject + every answer token AND the row is unambiguous inside that chunk
             (the subject occurs once in the whole document, or the chunk also shows grade and department)
  citation   the mapped citation names the right title, file, page and official URL
"""

from __future__ import annotations

import argparse, json, re, sys
from pathlib import Path

from dask.api.v1.mappers import to_citation_response
from dask.composition_root.config import Settings
from dask.composition_root.corpus_package import read_manifest, select_active
from dask.composition_root.wiring import build_parser
from dask.conversation.models import ResultSource
from dask.infrastructure.search.bm25 import InMemoryBm25Index
from dask.knowledge.chunking import chunk_document
from dask.knowledge.document import SourceDocument

ROOT = Path(__file__).resolve().parents[3]
PACKAGE = ROOT / "evaluation/corpus/school-v1"
TEXTBOOK = "textbook-list-2026"

# (id, query, grade, department, subject, answer tokens, note)
FACTS = [
    ("f01", "1학년 공통수학 교과서 출판사가 어디야?", "1학년", "학과공통", "공통수학", ["천재교과서(전)", "검정"], ""),
    ("f02", "1학년 프로그래밍 교재 뭐야?", "1학년", "공통과정", "프로그래밍", ["자기주도", "복두출판사"], ""),
    ("f03", "1학년 자료구조 교재는?", "1학년", "공통과정", "자료구조", ["쉬운", "자료구조", "한빛아카데미"], ""),
    ("f04", "2학년 한국사 교과서 출판사", "2학년", "학과공통", "한국사1", ["동아출판"], ""),
    ("f05", "2학년 군대윤리 교과서는 뭐야?", "2학년", "학과공통", "군대윤리", ["진영사"], "3학년의 '군리더십'과 혼동 가능"),
    ("f06", "2학년 소프트웨어개발과 운영체제 교재는?", "2학년", "소프트웨어개발과", "운영체제1", ["운영체제(한빛아카데미)"], "운영체제는 학과별로 3회 등장"),
    ("f07", "2학년 임베디드소프트웨어과 운영체제 교과서는?", "2학년", "임베디드소프트웨어과", "운영체제", ["서울특별시교육청"], "운영체제는 학과별로 3회 등장"),
    ("f08", "2학년 인공지능소프트웨어과 운영체제 교재", "2학년", "인공지능소프트웨어과", "운영체제1", ["운영체제(한빛아카데미)"], "운영체제는 학과별로 3회 등장"),
    ("f09", "2학년 인공지능소프트웨어과 인공지능론 교재는?", "2학년", "인공지능소프트웨어과", "인공지능론", ["텐서플로우", "홍릉과학출판사"], ""),
    ("f10", "2학년 소프트웨어개발과 객체 지향 프로그래밍 교재", "2학년", "소프트웨어개발과", "객체 지향", ["이것이", "자바다", "한빛미디어"], ""),
    ("f11", "2학년 임베디드소프트웨어과 임베디드 시스템 교과서 출판사", "2학년", "임베디드소프트웨어과", "임베디드 시스템", ["웅보출판사"], ""),
    ("f12", "3학년 소프트웨어개발과 소프트웨어공학 실무 교재는?", "3학년", "소프트웨어개발과", "소프트웨어공학 실무", ["쉽게", "소프트웨어", "공학", "한빛아카데미"], "인공지능소프트웨어과에도 같은 과목"),
    ("f13", "3학년 인공지능소프트웨어과 딥러닝 실무 교재는?", "3학년", "인공지능소프트웨어과", "딥러닝 실무", ["문제해결", "골든래빗"], ""),
    ("f14", "3학년 임베디드소프트웨어과 임베디드 리눅스 프로그래밍 교재", "3학년", "임베디드소프트웨어과", "임베디드 리눅스", ["북두출판사"], ""),
    ("f15", "3학년 인공지능소프트웨어과 빅데이터실무 교재", "3학년", "인공지능소프트웨어과", "빅데이터실무", ["생생", "한빛"], ""),
    ("f16", "3학년 소프트웨어개발과 서버 프로그래밍 실무 교재는?", "3학년", "소프트웨어개발과", "서버 프로그래밍 실무", ["백엔드", "골든래빗"], ""),
]
SUBJECT_COUNT_NOTE = "number of times the subject text occurs in the whole document"


def halves_parsed(source: SourceDocument):
    """DIAGNOSTIC ONLY (not a proposed parser change): the page cut into a left and a right half before
    `pdftotext -layout`, whitespace runs collapsed. It shows what a layout-aware extraction could buy."""
    import subprocess, tempfile
    from dask.knowledge.parsing import ParsedDocument, TextBoundary

    with tempfile.NamedTemporaryFile(suffix=".pdf") as tmp:
        tmp.write(source.content); tmp.flush()
        parts = []
        for x, w in ((0, 420), (420, 421)):
            out = subprocess.run(["pdftotext", "-layout", "-x", str(x), "-y", "0", "-W", str(w), "-H", "595", tmp.name, "-"],
                                 capture_output=True, text=True, check=True).stdout
            parts.append("\n".join(re.sub(r"[ \t]+", "  ", l).strip() for l in out.splitlines() if l.strip()))
    text = "\n".join(parts)
    return ParsedDocument(document_id=source.document_id, source_type="PDF", text=text,
                          boundaries=(TextBoundary("page", 1, 0, len(text)),))


def load_documents(package: Path, variant: str = "production"):
    numbered, errors = read_manifest(package)
    assert not errors, errors
    records = [r for _, r in numbered]
    active = set(select_active(numbered).active_ids)
    hold = {json.loads(l)["document_id"] for l in (package / "index-exclusions.jsonl").read_text("utf-8").splitlines() if l.strip()}
    keep = [r for r in records if (r["document_id"] in active and r["document_id"] not in hold) or r["document_id"] == TEXTBOOK]
    parser = build_parser(Settings())
    docs = []
    for r in keep:
        content = (package / r["local_path"]).read_bytes()
        source = SourceDocument(document_id=r["document_id"], source_type=r["source_type"], title=r["title"],
                                source_name=r["source_attachment_name"] or r["title"], source_uri=r["source_url"], content=content)
        parsed = halves_parsed(source) if variant == "halves" and r["document_id"] == TEXTBOOK else parser.parse(source)
        docs.append((r, source, chunk_document(parsed)))
    return docs


def build_indexes(docs):
    """(document index: one chunk-set per document, as production; chunk index: every chunk its own document)."""
    from dask.knowledge.indexing import _source_location, _source_ref  # the production mapping, used as is

    def meta(source: SourceDocument, chunk):
        return {"source": _source_ref(source), "source_location": _source_location(chunk)}

    doc_index, chunk_index = InMemoryBm25Index(), InMemoryBm25Index()
    all_chunks, all_meta, per_chunk, per_meta = [], [], [], []
    for _, source, chunks in docs:
        for chunk in chunks:
            m = meta(source, chunk)
            all_chunks.append(chunk); all_meta.append(m)
            per_chunk.append(_Alias(chunk, chunk.chunk_id)); per_meta.append(m)
    doc_index.index(all_chunks, all_meta); doc_index.mark_ready()
    chunk_index.index(per_chunk, per_meta); chunk_index.mark_ready()
    return doc_index, chunk_index


class _Alias:
    """A chunk presented with its own id as `document_id`, so the index ranks chunks, not documents."""

    def __init__(self, chunk, document_id):
        self.chunk_id, self.document_id, self.content = chunk.chunk_id, document_id, chunk.content


def norm(text: str) -> str:
    """Whitespace is layout, not content: compare on single-spaced text so both variants are judged alike."""
    return re.sub(r"\s+", " ", text)


def evaluate(package: Path, variant: str = "production") -> dict:
    docs = load_documents(package, variant)
    doc_index, chunk_index = build_indexes(docs)
    book = next(c for r, _, c in docs if r["document_id"] == TEXTBOOK)
    book_record = next(r for r, _, _ in docs if r["document_id"] == TEXTBOOK)
    book_ids = {c.chunk_id for c in book}
    full_text = norm("\n".join(c.content for c in book))
    rows = []
    for fid, query, grade, dept, subject, tokens, note in FACTS:
        gold = [c for c in book if norm(subject) in norm(c.content) and all(norm(t) in norm(c.content) for t in tokens)]
        multiplicity = full_text.count(norm(subject))
        docs_ranked = doc_index.search_generation(doc_index.publication.current, query, top_k=10)
        doc_rank = next((i + 1 for i, h in enumerate(docs_ranked) if h.document_id == TEXTBOOK), None)
        chunks_ranked = chunk_index.search_generation(chunk_index.publication.current, query, top_k=50)
        gold_ids = {c.chunk_id for c in gold}
        chunk_rank = next((i + 1 for i, h in enumerate(chunks_ranked) if h.chunk_id in gold_ids), None)
        rep = next((h for h in docs_ranked if h.document_id == TEXTBOOK), None)
        rep_is_gold = bool(rep and rep.chunk_id in gold_ids)
        dept_key = {"소프트웨어개발과": "개발과", "임베디드소프트웨어과": "임베디드", "인공지능소프트웨어과": "인공지능소프트웨어", "학과공통": "학과공통", "공통과정": "공통과정"}[dept]
        context = [bool(c) and (grade in norm(c.content)) and (dept_key in norm(c.content)) for c in gold]
        unambiguous = multiplicity == 1 or any(context)
        citation = None
        if rep is not None:
            src = ResultSource(title=rep.source.title, source_name=rep.source.source_name, source_type=rep.source.source_type,
                               source_uri=rep.source.source_uri, page=rep.source_location.page, evidence_text=rep.content)
            cited = to_citation_response(src)
            citation = {"title_ok": cited.title == book_record["title"],
                        "file_ok": cited.source_name == book_record["source_attachment_name"],
                        "page": getattr(cited.location, "page", None), "uri_ok": cited.source_uri == book_record["source_url"],
                        "excerpt_has_answer": all(norm(t) in norm(cited.excerpt) for t in tokens)}
        rows.append({"id": fid, "query": query, "grade": grade, "department": dept, "subject": subject, "note": note,
                     "gold_chunks": len(gold), "subject_occurrences": multiplicity,
                     "document_rank": doc_rank, "chunk_rank": chunk_rank, "rep_chunk_is_gold": rep_is_gold,
                     "gold_has_grade_and_dept_labels": any(context),
                     "linkable": bool(gold) and unambiguous, "citation": citation})
    n = len(rows)
    summary = {
        "queries": n, "chunks_in_document": len(book), "documents_in_index": len(docs),
        "gold_found_in_some_chunk": sum(r["gold_chunks"] > 0 for r in rows),
        "document_rank1": sum(r["document_rank"] == 1 for r in rows),
        "document_in_top3": sum(bool(r["document_rank"]) and r["document_rank"] <= 3 for r in rows),
        "gold_chunk_top1": sum(r["chunk_rank"] == 1 for r in rows),
        "gold_chunk_top3": sum(bool(r["chunk_rank"]) and r["chunk_rank"] <= 3 for r in rows),
        "gold_chunk_top5": sum(bool(r["chunk_rank"]) and r["chunk_rank"] <= 5 for r in rows),
        "representative_chunk_is_gold": sum(r["rep_chunk_is_gold"] for r in rows),
        "linkable": sum(r["linkable"] for r in rows),
        "citation_complete": sum(bool(r["citation"]) and all([r["citation"]["title_ok"], r["citation"]["file_ok"],
                                                               r["citation"]["page"] == 1, r["citation"]["uri_ok"]]) for r in rows),
        "citation_excerpt_has_answer": sum(bool(r["citation"]) and r["citation"]["excerpt_has_answer"] for r in rows),
    }
    summary["variant"] = variant
    return {"summary": summary, "rows": rows, "dense_retrieval": "not run (no cached embedding model; nothing downloaded)"}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--package", type=Path, default=PACKAGE)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--variant", choices=("production", "halves"), default="production")
    args = ap.parse_args(argv)
    result = evaluate(args.package, args.variant)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(result["summary"], ensure_ascii=False, indent=1))
    for r in result["rows"]:
        print(f"{r['id']} doc#{r['document_rank']} chunk#{r['chunk_rank']} rep_gold={r['rep_chunk_is_gold']!s:<5} "
              f"labels={r['gold_has_grade_and_dept_labels']!s:<5} x{r['subject_occurrences']} linkable={r['linkable']!s:<5} {r['query']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
