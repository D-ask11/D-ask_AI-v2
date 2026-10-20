"""Reconcile the NEIS academic schedule with the official academic-calendar PDF.

Decision (2026-10-19): neither source is trusted alone. Items both sources agree
on may be served; an item only one source has, or the two disagree on, is not
stated as fact until the school confirms it. The comparison therefore classifies
every date/event instead of dropping everything that differs:

    MATCH        same date, same event name (after whitespace/punctuation/semester-prefix
                 normalization) — servable
    ALIAS_MATCH  same date, names differ only by an entry of `NAME_ALIASES` — servable,
                 both names are kept in the finding
    PDF_ONLY     the PDF has it, NEIS does not — not servable; whether the official PDF
                 alone may be served is a separate decision
    NEIS_ONLY    NEIS has it, the PDF does not — not servable
    CONFLICT     the sources disagree about the same thing: different names on one date,
                 or an event whose dates match in part and differ at the boundary
                 (e.g. summer-vacation start) — not servable

Nothing is corrected. The classifier never picks a "winner", and the PDF reference
is itself a manual transcription (`data/official_calendar_*.json`) that a human must
check; this module says where the two inputs differ, not which one is right.

Not compared: grade qualifiers, and NEIS's weekly `토요휴업일` filler rows (counted as
ignored). For vacations the PDF labels weekdays only, so NEIS vacation rows on a
weekend or on a date the PDF lists as a holiday are ignored rather than reported as
disagreements.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

from dask.structured_lookup.models import ScheduleRecord

__all__ = [
    "NAME_ALIASES",
    "Finding",
    "FindingStatus",
    "OfficialCalendar",
    "OfficialItem",
    "ReconciliationReport",
    "normalize_name",
    "reconcile",
]

_DEFAULT_REFERENCE = Path(__file__).parent / "data" / "official_calendar_2026_0618.json"
_STRUCTURAL_NEIS_NAMES = frozenset({"토요휴업일"})

# Reviewable list of names treated as the same event. Everything else that differs
# is reported, including pairs a reader might consider equal (학교설명회 /
# 학교교육과정설명회, 2학년 휴업일 / 재량휴업일): equating them would be an inference.
NAME_ALIASES: tuple[tuple[str, str], ...] = (
    ("지방선거일", "전국지방선거"),
    ("대프콘", "프로젝트 발표회(대프콘)"),
    ("연합해커톤", "SW마고연합해커톤"),
    ("새해첫날", "신정"),
    ("추석연휴", "추석"),
    ("설날연휴", "설날"),
    ("스포츠클럽한마당", "학교스포츠클럽한마당"),
    ("신학년 준비", "신학년 집중 준비"),
)

_SEMESTER_PREFIX = re.compile(r"^[12]학기\s*")
_NON_WORD = re.compile(r"[^0-9a-z가-힣]")


def normalize_name(name: str) -> str:
    """Case, whitespace, punctuation, brackets and a leading `1학기`/`2학기` removed."""
    text = unicodedata.normalize("NFC", name).strip().lower()
    text = _SEMESTER_PREFIX.sub("", text)
    return _NON_WORD.sub("", text)


def _alias_groups() -> dict[str, int]:
    group_of: dict[str, int] = {}
    for index, pair in enumerate(NAME_ALIASES):
        for name in pair:
            group_of[normalize_name(name)] = index
    return group_of


_ALIAS_GROUP = _alias_groups()


def _canonical(norm: str) -> str:
    """Identity of an event across both sources (alias group, else the normalized name)."""
    group = _ALIAS_GROUP.get(norm)
    return f"alias:{group}" if group is not None else norm


class FindingStatus(StrEnum):
    MATCH = "MATCH"
    ALIAS_MATCH = "ALIAS_MATCH"
    PDF_ONLY = "PDF_ONLY"
    NEIS_ONLY = "NEIS_ONLY"
    CONFLICT = "CONFLICT"


_SERVABLE = frozenset({FindingStatus.MATCH, FindingStatus.ALIAS_MATCH})


@dataclass(frozen=True, slots=True)
class OfficialItem:
    date: dt.date
    name: str
    kind: str  # event | holiday | vacation

    @property
    def norm(self) -> str:
        return normalize_name(self.name)


@dataclass(frozen=True, slots=True)
class OfficialCalendar:
    document_id: str
    sha256: str
    items: tuple[OfficialItem, ...]

    @classmethod
    def load(cls, path: str | Path = _DEFAULT_REFERENCE) -> OfficialCalendar:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        items: list[OfficialItem] = []
        for entry in data["entries"]:
            kind = entry.get("kind", "event")
            for spec in entry["dates"]:
                for date in _expand(spec, weekdays_only=entry.get("weekdays_only", False)):
                    items.append(OfficialItem(date=date, name=entry["name"], kind=kind))
        return cls(data["document_id"], data["sha256"], tuple(sorted(items, key=_item_key)))


def _item_key(item: OfficialItem) -> tuple[dt.date, str]:
    return (item.date, item.name)


def _expand(spec: str, *, weekdays_only: bool) -> list[dt.date]:
    first, _, last = spec.partition("..")
    start = dt.date.fromisoformat(first)
    end = dt.date.fromisoformat(last) if last else start
    if end < start:
        raise ValueError(f"descending date range {spec!r}")
    days = [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]
    return [d for d in days if d.weekday() < 5] if weekdays_only else days


@dataclass(frozen=True, slots=True)
class Finding:
    date: dt.date
    status: FindingStatus
    official_names: tuple[str, ...] = ()
    neis_names: tuple[str, ...] = ()
    detail: str = ""

    @property
    def servable(self) -> bool:
        return self.status in _SERVABLE


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    findings: tuple[Finding, ...]
    ignored: dict[str, int] = field(default_factory=dict)
    official_document_id: str = ""
    official_sha256: str = ""

    @property
    def counts(self) -> dict[str, int]:
        return dict(Counter(f.status.value for f in self.findings))

    @property
    def servable(self) -> tuple[Finding, ...]:
        return tuple(f for f in self.findings if f.servable)

    @property
    def needs_confirmation(self) -> tuple[Finding, ...]:
        return tuple(f for f in self.findings if not f.servable)

    def to_dict(self) -> dict[str, Any]:
        return {
            "official_document_id": self.official_document_id,
            "official_sha256": self.official_sha256,
            "counts": self.counts,
            "ignored": dict(self.ignored),
            "findings": [
                {
                    "date": f.date.isoformat(),
                    "status": f.status.value,
                    "servable": f.servable,
                    "official": list(f.official_names),
                    "neis": list(f.neis_names),
                    "detail": f.detail,
                }
                for f in self.findings
            ],
        }

    def to_markdown(self) -> str:
        lines = [
            f"# NEIS ↔ 공식 PDF 대조 ({self.official_document_id})",
            "",
            f"- PDF sha256: `{self.official_sha256}`",
            f"- 집계: {self.counts}",
            f"- 비교 제외: {dict(self.ignored)}",
            "",
            "## 확인 필요 (제공 불가)",
            "",
            "| 날짜 | 상태 | 공식 PDF | NEIS | 설명 |",
            "|---|---|---|---|---|",
        ]
        for f in self.needs_confirmation:
            lines.append(
                f"| {f.date} | {f.status.value} | {', '.join(f.official_names) or '—'} | "
                f"{', '.join(f.neis_names) or '—'} | {f.detail} |"
            )
        return "\n".join(lines) + "\n"


def reconcile(
    neis: Iterable[ScheduleRecord], official: OfficialCalendar | None = None
) -> ReconciliationReport:
    official = official or OfficialCalendar.load()
    holiday_dates = {i.date for i in official.items if i.kind == "holiday"}
    vacation_keys = {_canonical(i.norm) for i in official.items if i.kind == "vacation"}

    ignored: Counter[str] = Counter()
    neis_by_date: dict[dt.date, list[ScheduleRecord]] = defaultdict(list)
    for record in neis:
        norm = normalize_name(record.event_name)
        if record.event_name in _STRUCTURAL_NEIS_NAMES:
            ignored["NEIS 토요휴업일 행"] += 1
            continue
        if _canonical(norm) in vacation_keys and (
            record.date.weekday() >= 5 or record.date in holiday_dates
        ):
            ignored["NEIS 방학 행(주말·공휴일)"] += 1
            continue
        neis_by_date[record.date].append(record)
    official_by_date: dict[dt.date, list[OfficialItem]] = defaultdict(list)
    for item in official.items:
        official_by_date[item.date].append(item)

    # Pass 1: agreements, per date. Pass 2 needs to know which events agree anywhere.
    dates = sorted(neis_by_date.keys() | official_by_date.keys())
    findings: list[Finding] = []
    leftovers: dict[dt.date, tuple[list[OfficialItem], list[ScheduleRecord]]] = {}
    for date in dates:
        matches, left_official, left_neis = _match_date(
            date, official_by_date.get(date, []), neis_by_date.get(date, [])
        )
        findings.extend(matches)
        leftovers[date] = (left_official, left_neis)
    boundary = _boundary_dates(findings, leftovers)
    # Pass 2: what is left. An item that continues an agreed multi-day event (adjacent to
    # a matched date, weekends skipped) but is missing on one side is a boundary conflict;
    # the rest is paired by date.
    for date in dates:
        findings.extend(_classify_leftovers(date, *leftovers[date], boundary))
    findings.sort(key=lambda f: (f.date, f.status.value, f.official_names, f.neis_names))
    return ReconciliationReport(
        findings=tuple(findings),
        ignored=dict(ignored),
        official_document_id=official.document_id,
        official_sha256=official.sha256,
    )


def _neighbours(date: dt.date) -> tuple[dt.date, ...]:
    """Adjacent days; a Friday and the following Monday count as adjacent (weekend gap)."""
    one = dt.timedelta(days=1)
    near = [date - one, date + one]
    if date.weekday() == 0:
        near.append(date - dt.timedelta(days=3))
    if date.weekday() == 4:
        near.append(date + dt.timedelta(days=3))
    return tuple(near)


def _boundary_dates(
    findings: Sequence[Finding],
    leftovers: dict[dt.date, tuple[list[OfficialItem], list[ScheduleRecord]]],
) -> set[tuple[dt.date, str]]:
    """Leftover (date, event) pairs that continue a run of dates the sources agree on."""
    anchored = {
        (f.date, _canonical(normalize_name((f.official_names or f.neis_names)[0])))
        for f in findings
        if f.servable
    }
    pending = {
        (date, _canonical(o.norm)) for date, (off, _) in leftovers.items() for o in off
    } | {
        (date, _canonical(normalize_name(n.event_name)))
        for date, (_, nei) in leftovers.items()
        for n in nei
    }
    boundary: set[tuple[dt.date, str]] = set()
    changed = True
    while changed:
        changed = False
        for date, canon in pending - boundary:
            if any((d, canon) in anchored or (d, canon) in boundary for d in _neighbours(date)):
                boundary.add((date, canon))
                changed = True
    return boundary


def _match_date(
    date: dt.date, official: Sequence[OfficialItem], neis: Sequence[ScheduleRecord]
) -> tuple[list[Finding], list[OfficialItem], list[ScheduleRecord]]:
    matches: list[Finding] = []
    left_official = list(official)
    left_neis = list(neis)
    for exact in (True, False):
        for o in list(left_official):
            for n in list(left_neis):
                n_norm = normalize_name(n.event_name)
                same = o.norm == n_norm if exact else _canonical(o.norm) == _canonical(n_norm)
                if not same:
                    continue
                status = FindingStatus.MATCH if exact else FindingStatus.ALIAS_MATCH
                detail = "" if exact else "이름 표기 차이(별칭 표 등록)"
                matches.append(Finding(date, status, (o.name,), (n.event_name,), detail))
                left_official.remove(o)
                left_neis.remove(n)
                break
    return matches, left_official, left_neis


def _classify_leftovers(
    date: dt.date,
    left_official: Sequence[OfficialItem],
    left_neis: Sequence[ScheduleRecord],
    boundary: set[tuple[dt.date, str]],
) -> list[Finding]:
    out: list[Finding] = []
    rest_official: list[OfficialItem] = []
    rest_neis: list[ScheduleRecord] = []
    for o in left_official:
        if (date, _canonical(o.norm)) in boundary:
            out.append(
                Finding(
                    date,
                    FindingStatus.CONFLICT,
                    (o.name,),
                    (),
                    "다른 날짜에서는 일치하나 이 날짜는 공식 PDF에만 있음(기간 경계 불일치)",
                )
            )
        else:
            rest_official.append(o)
    for n in left_neis:
        if (date, _canonical(normalize_name(n.event_name))) in boundary:
            out.append(
                Finding(
                    date,
                    FindingStatus.CONFLICT,
                    (),
                    (n.event_name,),
                    "다른 날짜에서는 일치하나 이 날짜는 NEIS에만 있음(기간 경계 불일치)",
                )
            )
        else:
            rest_neis.append(n)

    if rest_official and rest_neis:
        out.append(
            Finding(
                date,
                FindingStatus.CONFLICT,
                tuple(o.name for o in rest_official),
                tuple(n.event_name for n in rest_neis),
                "같은 날짜에 서로 다른 일정명",
            )
        )
    else:
        for o in rest_official:
            out.append(Finding(date, FindingStatus.PDF_ONLY, (o.name,), (), "공식 PDF에만 있음"))
        for n in rest_neis:
            out.append(Finding(date, FindingStatus.NEIS_ONLY, (), (n.event_name,), "NEIS에만 있음"))
    return out
