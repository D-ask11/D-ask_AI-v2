"""M7-4: draft manifest records for documents collected/held locally and dry-run them through
`corpus_tools.validate` in a temporary copy of the package. The real package is never written.

    python -m evaluation.crawl.tools.m7_register_proposal --main-corpus <school-v1 dir with raw/ and held/raw/> --out <dir>

Writes `<out>/proposed-manifest-records.jsonl` (the draft lines) and prints the validator result
for each variant. Registration itself (editing the real manifest.jsonl / corpus-scope.yaml) is a
reviewed human step, not done here.
"""

from __future__ import annotations

import argparse, json, shutil, sys, tempfile
from pathlib import Path

from scripts import corpus_tools

BOARD = "https://dsmhs.djsch.kr/boardCnts/view.do?action=view&boardID={b}&boardSeq={s}&lev=0&m={m}"
STORE = Path(__file__).resolve().parents[1] / "dsmhs-store"


def record(doc_id, topic, title, board, seq, menu, name, published, year, path: Path, local_dir) -> dict:
    size, sha = corpus_tools.digest(path)
    return {"document_id": doc_id, "topic_slug": topic, "title": title, "source_type": path.suffix[1:].upper(),
            "source_url": BOARD.format(b=board, s=seq, m=menu), "source_attachment_name": name,
            "published_at": published, "target_academic_year": year, "local_path": f"raw/{local_dir}/{name}",
            "sha256": sha, "size_bytes": size, "supersedes": None}


def drafts(held: Path) -> dict[str, list[tuple[dict, Path]]]:
    state = json.loads((STORE / "state.json").read_text(encoding="utf-8"))["entries"]
    key = next(k for k in state if k.startswith("9655550/"))
    book = STORE / state[key]["local_path"]
    textbook = (record("textbook-list-2026", "textbook-list", "2026학년도 전학년 교과용도서(교과서) 목록", "54793", "9655550", "0201",
                       state[key]["attachment_name"], "2026-03-05", 2026, book, "9655550"), book)
    plans = []
    for grade in (1, 2, 3):
        name = f"2026학년도 {grade}학년 1학기 평가계획 안내.pdf"
        path = held / "held/raw/9698986" / name
        plans.append((record(f"assessment-plan-grade{grade}-2026-s1", f"assessment-plan-grade{grade}", "2026학년도 1학기 평가계획 안내",
                             "54794", "9698986", "0202", name, "2026-04-06", 2026, path, "9698986"), path))
    return {"A_textbook_only": [textbook], "B_textbook_plus_assessment_plans_per_grade_slug": [textbook] + plans}


def dry_run(main: Path, extra: list[tuple[dict, Path]]) -> list[str]:
    with tempfile.TemporaryDirectory() as tmp:
        pkg = Path(tmp) / "school-v1"
        pkg.mkdir()
        shutil.copy(main / "corpus-scope.yaml", pkg / "corpus-scope.yaml")
        shutil.copytree(main / "raw", pkg / "raw")
        lines = (main / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
        registered = {json.loads(l)["document_id"] for l in lines}
        for rec, src in extra:
            if rec["document_id"] in registered:
                continue  # already in the package: the variant adds only what is missing
            target = pkg / rec["local_path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, target)  # byte-preserving
            lines.append(json.dumps(rec, ensure_ascii=False))
        (pkg / "manifest.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
        return corpus_tools.validate(pkg)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--main-corpus", required=True, type=Path)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--held-root", type=Path, help="directory holding held/raw (default: --main-corpus)")
    args = ap.parse_args(argv)
    variants = drafts(args.held_root or args.main_corpus)
    args.out.mkdir(parents=True, exist_ok=True)
    seen: dict[str, dict] = {}
    for name, extra in variants.items():
        for rec, _ in extra:
            seen[rec["document_id"]] = rec
    (args.out / "proposed-manifest-records.jsonl").write_text(
        "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in seen.values()), encoding="utf-8")
    baseline = dry_run(args.main_corpus, [])
    print(f"baseline (current package): {'PASS' if not baseline else baseline}")
    status = 0
    for name, extra in variants.items():
        errors = dry_run(args.main_corpus, extra)
        print(f"{name}: {'PASS' if not errors else 'FAIL'}")
        for e in errors:
            print("   ", e)
        status |= bool(errors) and name.startswith("A_")
    return int(status)


if __name__ == "__main__":
    raise SystemExit(main())
