"""Builders for NEIS-shaped answers; no test here ever touches the network.

The row layouts follow answers captured from the real endpoints on 2026-10-19
(`mealServiceDietInfo`, `SchoolSchedule`) and 2026-11-11 (`hisTimetable`); the contents are synthetic.
No real timetable row is kept in the repository.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from dask.structured_lookup import NeisConfig
from dask.structured_lookup.errors import NeisTransportError

KEY = "TESTKEY-do-not-leak-0123456789"
ATPT = "G10"
SCHOOL = "7430310"
SEOUL = dt.timezone(dt.timedelta(hours=9))


def config(**overrides: Any) -> NeisConfig:
    return NeisConfig(api_key=KEY, **overrides)


def ok(endpoint: str, rows: Sequence[Mapping[str, Any]], total: int | None = None) -> bytes:
    body = {
        endpoint: [
            {
                "head": [
                    {"list_total_count": len(rows) if total is None else total},
                    {"RESULT": {"CODE": "INFO-000", "MESSAGE": "정상 처리되었습니다."}},
                ]
            },
            {"row": list(rows)},
        ]
    }
    return json.dumps(body, ensure_ascii=False).encode()


def result_only(code: str, message: str = "") -> bytes:
    return json.dumps({"RESULT": {"CODE": code, "MESSAGE": message}}, ensure_ascii=False).encode()


def meal_row(
    ymd: str,
    code: str = "2",
    dishes: str = "흑미밥 <br/>돼지고기짜글이 (5.6.10.13)<br/>김치 (9)",
    *,
    load: str = "20261019",
    cal: str = "900.0 Kcal",
    school: str = SCHOOL,
) -> dict[str, Any]:
    names = {"1": "조식", "2": "중식", "3": "석식"}
    return {
        "ATPT_OFCDC_SC_CODE": ATPT,
        "ATPT_OFCDC_SC_NM": "대전광역시교육청",
        "SD_SCHUL_CODE": school,
        "SCHUL_NM": "대덕소프트웨어마이스터고등학교",
        "MMEAL_SC_CODE": code,
        "MMEAL_SC_NM": names.get(code, "?"),
        "MLSV_YMD": ymd,
        "MLSV_FGR": 191.0,
        "DDISH_NM": dishes,
        "ORPLC_INFO": "쌀 : 국내산<br/>배추 : 국내산<br/>비고 : ",
        "CAL_INFO": cal,
        "NTR_INFO": "탄수화물(g) : 137.1<br/>단백질(g) : 33.9",
        "MLSV_FROM_YMD": ymd,
        "MLSV_TO_YMD": ymd,
        "LOAD_DTM": load,
    }


def schedule_row(
    ymd: str,
    name: str,
    *,
    day_type: str = "해당없음",
    grades: str = "YYY",
    load: str = "20261019",
    school: str = SCHOOL,
) -> dict[str, Any]:
    flags = list(grades) + ["*"] * (6 - len(grades))
    return {
        "ATPT_OFCDC_SC_CODE": ATPT,
        "SD_SCHUL_CODE": school,
        "AY": "2026",
        "AA_YMD": ymd,
        "ATPT_OFCDC_SC_NM": "대전광역시교육청",
        "SCHUL_NM": "대덕소프트웨어마이스터고등학교",
        "DGHT_CRSE_SC_NM": "주간",
        "SCHUL_CRSE_SC_NM": "고등학교",
        "EVENT_NM": name,
        "EVENT_CNTNT": "",
        "ONE_GRADE_EVENT_YN": flags[0],
        "TW_GRADE_EVENT_YN": flags[1],
        "THREE_GRADE_EVENT_YN": flags[2],
        "FR_GRADE_EVENT_YN": flags[3],
        "FIV_GRADE_EVENT_YN": flags[4],
        "SIX_GRADE_EVENT_YN": flags[5],
        "SBTR_DD_SC_NM": day_type,
        "LOAD_DTM": load,
    }


def timetable_row(
    ymd: str,
    grade: str | int = "2",
    class_name: str | int = "1",
    period: str | int = "1",
    subject: str = "자료 구조",
    *,
    department: str | None = "소프트웨어개발과",
    classroom: str | None = None,
    load: str | None = "20261111",
    school: str = SCHOOL,
    atpt: str = ATPT,
    ay: str | int = "2026",
    sem: str | int = "2",
    drop: Sequence[str] = (),
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """One `hisTimetable` row, all sixteen fields as NEIS sends them (strings).

    `classroom` defaults to the class name, as in every real row seen. `department=None` and
    `load=None` send those fields as `null`; `drop` leaves fields out altogether; `extra` adds fields.
    """
    row: dict[str, Any] = {
        "ATPT_OFCDC_SC_CODE": atpt,
        "ATPT_OFCDC_SC_NM": "대전광역시교육청",
        "SD_SCHUL_CODE": school,
        "SCHUL_NM": "대덕소프트웨어마이스터고등학교",
        "AY": ay,
        "SEM": sem,
        "ALL_TI_YMD": ymd,
        "DGHT_CRSE_SC_NM": "주간",
        "ORD_SC_NM": "공업계",
        "DDDEP_NM": department,
        "GRADE": grade,
        "CLRM_NM": str(class_name) if classroom is None else classroom,
        "CLASS_NM": class_name,
        "PERIO": period,
        "ITRT_CNTNT": subject,
        "LOAD_DTM": load,
    }
    for name in drop:
        row.pop(name)
    row.update(extra or {})
    return row


class FakeTransport:
    """Serves queued answers (bytes) or raises queued exceptions; records every URL."""

    def __init__(self, *answers: bytes | Exception | Callable[[str], bytes]) -> None:
        self._answers = list(answers)
        self.urls: list[str] = []

    def __call__(self, url: str, timeout: float) -> bytes:
        self.urls.append(url)
        if not self._answers:
            raise AssertionError("unexpected extra request")
        answer = self._answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        if callable(answer):
            return answer(url)
        return answer


def timeout_error() -> Exception:
    return NeisTransportError("NEIS request timed out")
