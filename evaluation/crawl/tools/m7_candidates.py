"""M7-3: classify school documents as 2026학년도 collection candidates (no network).

Inputs already on disk (nothing is requested here):
  - evaluation/corpus/school-v1/candidate-survey.md   candidate tables and the held list (§8.2)
  - evaluation/corpus/school-v1/manifest.jsonl, index-exclusions.jsonl
  - evaluation/crawl/m7-3/board-54793-list.jsonl      list pages (title/date only)
  - evaluation/crawl/dsmhs-store/state.json           files collected in M7-2

Output: evaluation/crawl/m7-3/candidates.jsonl, one record per document (or per post when
its attachments are unknown), and a summary on stdout.

Status (the user's M7-3 definitions):
  ELIGIBLE      the official title / attachment name / manifest says it applies to 2026학년도
  NEEDS_REVIEW  the applicable year or the validity is not established
  EXCLUDED      another year only, not student guidance, personal-data risk, out of scope
  MISSING       no official document of that type was found (one row per type)

Facts that stay separate: `published_at` (board date) is never turned into
`target_academic_year`; `published_academic_year_hint` is a labelled inference and is
never used to decide a status. A year seen only in a title is `year_evidence="title"`;
the corpus manifest requires the body to be read (M4), so `body_check_needed` stays true
until then. `auto_register` is always false: nothing here writes a manifest or an index.
"""

from __future__ import annotations

import json, re, shutil, subprocess, sys
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[3]
SURVEY = ROOT / "evaluation/corpus/school-v1/candidate-survey.md"
CORPUS = ROOT / "evaluation/corpus/school-v1"
LIST_54793 = ROOT / "evaluation/crawl/m7-3/board-54793-list.jsonl"
STORE_STATE = ROOT / "evaluation/crawl/dsmhs-store/state.json"
OUT = ROOT / "evaluation/crawl/m7-3/candidates.jsonl"

TARGET = 2026
TYPES = ["공지사항", "가정통신문", "학생생활규정", "기숙사", "교외체험학습·출결", "방과후학교", "취업·현장실습"]
BOARD_TYPE = {"54793": "공지사항", "54794": "가정통신문"}
SUPPORTED = {".pdf", ".hwp", ".hwpx", ".txt"}

# Specific topics first; a post falls back to its board's type.
TOPIC_RULES = [
    ("학생생활규정", r"생활규정|생활 규칙|학교 생활 규칙|학칙|신구대조"),
    ("기숙사", r"기숙사|우정관|입사|퇴사|귀가|생활수칙|외박|잔류"),
    ("교외체험학습·출결", r"교외체험|체험학습|출결|결석|지각|조퇴|가정학습"),
    ("방과후학교", r"방과후"),
    ("취업·현장실습", r"취업|현장실습"),
]
# Exclusion rules, in order. (code, pattern, status)
EXCLUDE_RULES = [
    ("AGENTS_SCOPE_MEALS_TIMETABLE", r"급식|식단|시간표", "EXCLUDED"),
    ("RECRUITMENT", r"채용|교원 선발|교사 선발|선발 공고|지원자 서식", "EXCLUDED"),
    ("PII_RISK_NAME_LIST", r"명단|합격자|수상자", "EXCLUDED"),
    ("ADMISSION_NOT_IN_7_TYPES", r"입학전형|전형 ?요강|입학설명회|신입생 입학|입학상담", "EXCLUDED"),
    ("DRAFT_NOT_IN_FORCE", r"초안|개정 발의|의견 수렴", "EXCLUDED"),
    ("NOT_STUDENT_GUIDANCE", r"홍보|공모|경진대회|캠페인|연금|만족도|설문|세미나|연수|졸업생", "EXCLUDED"),
    ("AUDIENCE_NOT_STUDENT", r"학부모위원|운영위원회", "NEEDS_REVIEW"),
]
RULE_WORDS = r"규정|규칙|수칙|절차|생활 안내"


def years_in(text: str) -> set[int]:
    found = {int(y) for y in re.findall(r"(20\d\d)\s*학년도", text)}
    found |= {int(y) for y in re.findall(r"(20\d\d)\s*(?:년)?\s*[12]학기", text)}
    return found


def hint_year(published_at: str | None) -> int | None:
    """Academic year the post date falls in (Mar-Feb). A labelled inference, never a status input."""
    if not published_at:
        return None
    y, m = int(published_at[:4]), int(published_at[5:7])
    return y if m >= 3 else y - 1


def ids_from_url(url: str | None) -> tuple[str | None, str | None]:
    if not url:
        return None, None
    q = parse_qs(urlparse(url).query)
    return (q.get("boardID", [None])[0], q.get("boardSeq", [None])[0])


def survey_rows() -> list[dict]:
    """Rows of the P0/P1/P2 candidate tables (11 cells; the held list in §8.2 has 9)."""
    rows = []
    for line in SURVEY.read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split(" | ")]
        if line.startswith("| P") and len(cells) == 11 and re.fullmatch(r"P\d-\d+", cells[0]):
            board, seq = ids_from_url(cells[10])
            rows.append({"survey_id": cells[0], "title": cells[2], "attachment_name": cells[3], "format": cells[4],
                         "published_at": cells[5] if re.fullmatch(r"\d{4}-\d\d-\d\d", cells[5]) else None,
                         "board_id": board, "post_id": seq, "source_url": cells[10]})
    return rows


def held_codes() -> dict[tuple[str, str], str]:
    out = {}
    for line in SURVEY.read_text(encoding="utf-8").splitlines():
        m = re.match(r"\| (P\d-\d+) \| (\d{7}) \| (.+?) \| (PDF|HWP|HWPX) \| [\d,]+ \| `[0-9a-f]{64}` \| (H-[A-Z0-9-]+) \|", line)
        if m:
            out[(m.group(2), m.group(3))] = m.group(5)
    return out


def image_only_pdf(path: Path) -> bool | None:
    """True when pdftotext finds no text on the first pages (a scanned PDF); None if it cannot tell."""
    if shutil.which("pdftotext") is None or not path.is_file():
        return None
    done = subprocess.run(["pdftotext", "-l", "5", str(path), "-"], capture_output=True, timeout=60)
    return done.returncode == 0 and not done.stdout.strip()


def registrable(rec: dict) -> bool:
    """Whether a person may take this record to manifest registration. Never automatic."""
    return rec["status"] == "ELIGIBLE" and not rec["blockers"] and rec["auto_register"] is False


def classify(rec: dict) -> dict:
    text = f"{rec['title']} {rec.get('attachment_name') or ''}"
    kind = "RULE" if re.search(RULE_WORDS, text) else "EVENT"
    typ = next((t for t, p in TOPIC_RULES if re.search(p, text)), BOARD_TYPE.get(rec.get("board_id") or "", "공지사항"))
    registered = "manifest_year" in rec  # a corpus record: its year was read from the document (null = year-independent)
    years = {rec["manifest_year"]} if registered and rec["manifest_year"] is not None else years_in(text)
    evidence = "manifest" if registered and rec["manifest_year"] is not None else ("title" if years else "none")
    body_only = (rec.get("attachment_name") or "").startswith("(첨부 없음")
    ext = Path(rec["attachment_name"]).suffix.lower() if rec.get("attachment_name") and not body_only else None
    status, reason = None, None
    for code, pattern, st in EXCLUDE_RULES:
        if re.search(pattern, text) and not (code == "NOT_STUDENT_GUIDANCE" and typ not in BOARD_TYPE.values()):
            status, reason = st, code
            break
    if status is None and ext is not None and ext not in SUPPORTED:
        status, reason = "EXCLUDED", "UNSUPPORTED_FORMAT"
    if status is None:
        if years and min(years) > TARGET:
            status, reason = "EXCLUDED", f"OTHER_YEAR_ONLY:{','.join(map(str, sorted(years)))}"
        elif years == {TARGET}:
            status, reason = "ELIGIBLE", None
        elif TARGET in years:
            status, reason = "NEEDS_REVIEW", "MIXED_YEARS:" + ",".join(map(str, sorted(years)))
        elif years and kind == "EVENT":
            status, reason = "EXCLUDED", f"OTHER_YEAR_ONLY:{','.join(map(str, sorted(years)))}"
        elif years:
            status, reason = "NEEDS_REVIEW", f"RULE_OTHER_YEAR_VALIDITY_UNKNOWN:{','.join(map(str, sorted(years)))}"
        elif registered and kind == "RULE":
            status, reason = "NEEDS_REVIEW", "RULE_VALIDITY_UNCONFIRMED"
        else:
            status, reason = "NEEDS_REVIEW", "YEAR_NOT_STATED"
    if body_only and status in ("ELIGIBLE", "NEEDS_REVIEW"):
        status, reason = "NEEDS_REVIEW", "BODY_ONLY_NO_ATTACHMENT"
    blockers = []
    if rec.get("hold_code") == "H-SCAN" or rec.get("image_only"):
        blockers.append("IMAGE_ONLY_PDF")
    if rec.get("hold_code") in ("H-M7", "H-YEAR", "H-IDX-2025CAL"):
        blockers.append(f"CORPUS_HOLD:{rec['hold_code']}")
    if rec.get("serving_hold"):
        blockers.append(f"SERVING_HOLD:{rec['serving_hold']}")
    if rec.get("login_required"):
        blockers.append("LOGIN_REQUIRED_SOURCE")
        if status == "ELIGIBLE":
            status, reason = "NEEDS_REVIEW", "SERVING_PERMISSION_UNCONFIRMED_LOGIN_BOARD"
    priority = None
    if status != "EXCLUDED":
        priority = 1 if typ in TYPES[2:] else 2
    return {**rec, "type": typ, "kind": kind, "status": status, "reason_code": reason,
            "target_academic_year": (TARGET if years == {TARGET} else (sorted(years)[0] if len(years) == 1 else None)),
            "years_seen": sorted(years), "year_evidence": evidence,
            "published_academic_year_hint": hint_year(rec.get("published_at")),
            "body_check_needed": evidence != "manifest", "blockers": blockers, "auto_register": False,
            "priority": priority}


def build() -> list[dict]:
    survey = survey_rows()
    held = held_codes()
    manifest = [json.loads(l) for l in (CORPUS / "manifest.jsonl").read_text(encoding="utf-8").splitlines()]
    exclusions = {json.loads(l)["document_id"]: json.loads(l)["reason_code"]
                  for l in (CORPUS / "index-exclusions.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()}
    store = json.loads(STORE_STATE.read_text(encoding="utf-8"))["entries"] if STORE_STATE.is_file() else {}
    by_key: dict[tuple, dict] = {}

    def put(rec):
        by_key.setdefault((rec.get("post_id") or rec["title"], rec.get("attachment_name") or ""), {}).update(rec)

    for r in survey:
        r["collection_state"] = "NOT_DOWNLOADED"
        r["hold_code"] = held.get((r["post_id"], r["attachment_name"]))
        if r["hold_code"]:
            r["collection_state"] = "HELD_LOCAL_RAW"
        put(r)
    for m in manifest:
        board, seq = ids_from_url(m["source_url"])
        put({"title": m["title"], "attachment_name": m["source_attachment_name"], "format": m["source_type"],
             "published_at": m["published_at"], "board_id": board, "post_id": seq, "source_url": m["source_url"],
             "manifest_year": m["target_academic_year"], "document_id": m["document_id"],
             "collection_state": "REGISTERED_IN_MANIFEST", "serving_hold": exclusions.get(m["document_id"]),
             "login_required": m["document_id"] == "dormitory-life-2026"})
    for key, e in store.items():
        put({"title": "", "attachment_name": e["attachment_name"], "post_id": e["post_id"], "format": e["source_type"],
             "published_at": e["published_at"], "source_url": e["source_url"], "board_id": "54793",
             "collection_state": "COLLECTED_M7_2", "local_path": e["local_path"], "sha256": e["sha256"],
             "image_only": e["source_type"] == "PDF" and bool(image_only_pdf(STORE_STATE.parent / e["local_path"]))})
    known_posts = {k[0] for k in by_key}
    for line in LIST_54793.read_text(encoding="utf-8").splitlines():
        p = json.loads(line)
        if p["post_id"] in known_posts:
            for k, v in list(by_key.items()):  # fill a title the store record lacks
                if k[0] == p["post_id"] and not v.get("title"):
                    v["title"] = p["title"]
            continue
        put({"title": p["title"], "attachment_name": None, "format": "unknown", "published_at": p["published_at"],
             "board_id": p["board_id"], "post_id": p["post_id"],
             "source_url": f"https://dsmhs.djsch.kr/boardCnts/view.do?action=view&boardID={p['board_id']}&boardSeq={p['post_id']}&lev=0&m=0201",
             "collection_state": "LIST_ONLY_ATTACHMENTS_UNKNOWN"})
    out = [classify(v) for v in by_key.values() if v.get("title") or v.get("attachment_name")]
    out += missing_rows(out)
    return out


def missing_rows(records: list[dict]) -> list[dict]:
    coverage = {
        "공지사항": "54793 목록 최근 50건 직접 확인 + 조사(111건, 2026-10-09). 첨부 상세는 일부만 열람.",
        "가정통신문": "54794 는 2026-10-09 조사 기록만 사용. 이번 단계 라이브 조회 없음(허가 범위 미확인).",
        "학생생활규정": "홈페이지 게시판에 규정 게시판 없음(메뉴 확인). 학교알리미 공시본(2025-06-26)만 등록. 2026 개정 여부 미확인.",
        "기숙사": "기숙사 게시판 54813 은 로그인 필요(10건). 본문 snapshot 1건만 보유. 로그인 우회 안 함.",
        "교외체험학습·출결": "2025학년도 안내문만 확인. 2026학년도본 미확인. 양식 페이지(m=0510)는 형식 미확인.",
        "방과후학교": "2026 1·2학기 강좌 안내, 수강료 안내 확보. 방과후학교 전용 메뉴는 권한 필요.",
        "취업·현장실습": "게시판 '취업지원' 54806 (m=0211) 을 메뉴에서 확인. 허가 범위 미확인이라 목록을 조회하지 않음.",
    }
    rows = []
    for t in TYPES:
        eligible = [r for r in records if r["type"] == t and r["status"] == "ELIGIBLE"]
        if eligible:
            continue
        review = [r.get("document_id") or r.get("attachment_name") or r["title"] for r in records
                  if r["type"] == t and r["status"] == "NEEDS_REVIEW"][:6]
        rows.append({"title": f"[{t}] 2026학년도 적용이 확인된 공식 문서", "type": t, "status": "MISSING",
                     "reason_code": "NO_ELIGIBLE_DOCUMENT_FOUND" if t != "취업·현장실습" else "BOARD_NOT_QUERIED",
                     "searched": coverage[t], "not_substituted_review_candidates": review, "auto_register": False})
    return rows


def main() -> int:
    records = build()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text("".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in records), encoding="utf-8")
    print(f"{len(records)} records -> {OUT.relative_to(ROOT)}")
    for status, n in sorted(Counter(r["status"] for r in records).items()):
        print(f"  {status:<13}{n}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
