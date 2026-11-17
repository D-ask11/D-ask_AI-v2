# NEIS 시간표와 학교 공식 시간표의 대조 절차

> 상태: 도구와 기록 형식(schema 2)만 구현되어 있다. **이 저장소에는 실제 공식 시간표도, 실제 검증 기록도 없다.**
> 운영에서 시간표 조회를 켜는 일(`DASK_STRUCTURED_TIMETABLE_ENABLED`), 갱신 타이머, 상태 점검은 이 문서의 범위가 아니다(후속 PR-4B).
> 계약은 `docs/product/api-specification.md` §5.4.4, 구현은 `src/dask/structured_lookup/timetable_verification.py`·`timetable_comparison.py`,
> 명령은 `scripts/timetable_compare.py`.

## 1. 무엇이 "검증"인가

검증되는 것은 **학급의 하루**(학년, 반, 날짜)다. 사람이 그날 NEIS가 가진 `(교시, 과목)` 전체를 학교 공식 시간표와 비교하고,
두 명 이상이 받아들였다는 기록이 그 하루의 해시와 함께 남는다. 서버는 요청마다 지금 NEIS가 가진 내용의 해시를 다시 계산해
기록과 같을 때만 그 날을 답한다. 스냅샷 전체의 해시는 보지 않는다 — 수집 기간이 움직일 때마다 바뀌기 때문이다.

- 공식 자료에 **언급되지 않은 날은 검증 범위 밖**이다. 수업이 없다는 뜻으로 읽지 않는다. 수업이 없는 날은 공식 자료가 `NO_LESSON`으로 **명시**해야 한다.
- 검증되지 않은 날은 NEIS에 레코드가 있든 없든, 수집 기간 안이든 밖이든 **답하지 않는다**(날짜 전용 안내문). `LESSONS`로 검증된 날은 NEIS가 지금 같은 레코드를 가졌을 때만, `NO_LESSON`으로 검증된 날은 NEIS에 레코드가 없을 때만 답한다. 그 밖(내용 변경, 레코드 사라짐, 수집 기간 이탈)은 변경 전용 안내문이다.
- 대조한 뒤 그 날의 NEIS 내용이 바뀌면(과목, 교시 추가·삭제, 같은 교시의 레코드 수) 그 날만 닫힌다. 다시 대조해 새 검증을 기록하면 열린다.
- 여러 검증이 같은 날을 가지면 **검증일이 가장 늦은 검증**이 정한다. 같은 검증일에 해시가 다르면 충돌이라 그 날은 닫힌다.
- 검증은 검증일로부터 90일 뒤 만료된다(정확히 90일이면 이미 만료).

## 2. 공식 시간표 파일

UTF-8 CSV, 머리글은 정확히 `date,grade,class,kind,period,subject`.

```
date,grade,class,kind,period,subject
2026-11-11,2,1,LESSON,1,국어
2026-11-11,2,1,LESSON,2,수학
2026-11-15,2,1,NO_LESSON,,
```

- `LESSON`: `period`(0~15)와 `subject` 필수. 같은 교시에 여러 과목이면 행을 여러 개 적는다(같은 행의 반복도 그대로 센다).
- `NO_LESSON`: 그 학급이 그 날 수업이 없다고 **공식 자료가 말한** 날. `period`·`subject`는 비운다.
- 한 학급의 하루가 `LESSON`과 `NO_LESSON`을 함께 가질 수 없다.
- 과목 문자열은 있는 그대로 비교한다(공백·표기·`[보강]` 접두 포함). 다르면 차이다.
- 이 파일과 보고서·기록은 **저장소 밖**에 둔다. 도구는 저장소 안의 경로를 거부한다.

## 3. 비교(읽기 전용)

```bash
python scripts/timetable_compare.py compare --cache-dir /var/lib/dask/neis-cache --official /secure/official.csv
```

NEIS를 호출하지 않고 키를 읽지 않으며 캐시 디렉터리에 쓰지 않는다. 스냅샷이 서비스될 수 없는 상태(없음, 손상, 72시간 초과)이면 오류다.
학급·날짜·교시마다 비교하고 모든 차이를 `mismatch_id`와 함께 출력한다. `--format json`은 보고서 전체이고 `--report-out`으로 저장한다.

| 종류 | 뜻 | 설명 가능 |
|---|---|---|
| `ONLY_IN_OFFICIAL` | 공식에 있는 교시가 NEIS에 없다 | 예 |
| `ONLY_IN_NEIS` | NEIS에 있는 교시가 공식에 없다 | 예 |
| `SUBJECT_DIFFERENT` | 같은 교시인데 과목(또는 레코드 수)이 다르다 | 예 |
| `OFFICIAL_NO_LESSON` | 공식은 수업 없음, NEIS에는 행이 있다 | **아니오** |
| `NEIS_NO_ROWS` | 공식은 수업이 있는 날, NEIS에는 그 날 행이 하나도 없다 | **아니오** |
| `NEIS_UNKNOWN` | NEIS가 답할 수 없는 날(미등록, 수집 기간 밖) | **아니오** |
| `CLASS_NOT_IN_NEIS` | NEIS에 없는 학급 | **아니오** |

종료 코드: `0` 모두 일치(또는 설명·승인됨), `1` 차이가 남음, `2` 입력·설정 오류.

## 4. 차이의 설명과 승인

설명 파일은 **제안**이다. 파일이 있다는 것만으로는 아무것도 승인되지 않는다.

```
mismatch_id,reason,approved_by,approved_on
<보고서의 mismatch_id>,공식 표기는 약칭,데이터 담당,2026-11-10
```

- `approved_by`는 이 검증의 `--approver` 중 한 명이어야 하고, `approved_on`은 검증일을 넘을 수 없다.
- `--confirm-explained N`: 운영자가 **직접 검토한 설명의 개수**를 말한다. 설명 개수와 다르면 거부한다.
- `mismatch_id`는 그 차이의 값(공식·NEIS 과목, 날짜, 교시)을 해시한 것이다. 데이터나 파일이 바뀌어 차이가 달라지면 id가 달라져, 예전 설명은 "현재 존재하지 않는 차이"로 오류가 된다 — 다른 차이를 덮을 수 없다.
- 설명할 수 없는 종류(날 자체의 성격이 다른 경우: NEIS가 답할 수 없는 날, 없는 학급, 공식은 수업 없음인데 NEIS에 행이 있는 날, 공식은 수업인데 NEIS에 행이 없는 날)와 설명되지 않은 차이가 남아 있으면 기록을 만들지 않는다. 그런 날은 검증되지 않은 날로 남는다.

## 5. 기록

```bash
python scripts/timetable_compare.py record \
  --cache-dir /var/lib/dask/neis-cache --official /secure/official.csv \
  --report-out /secure/report-20261110.json --out /secure/timetable-verification.json \
  --approver "기술 담당" --approver "데이터 담당" \
  --official-kind SCHOOL_SCREEN --official-description "…" --official-provided-by "…" --official-provided-on 2026-11-09 \
  [--explain /secure/explain.csv --confirm-explained N] [--ledger /secure/timetable-verification.json] [--verified-on 2026-11-10]
```

- 비교를 다시 하고, 모든 날이 일치하거나 설명·승인된 때만 보고서(`--report-out`)와 기록(`--out`)을 쓴다. 기록에는 보고서의 SHA-256과 공식 파일의 SHA-256이 들어간다.
- `--ledger`: 기존 기록에 검증 하나를 **추가**한다(만료된 검증은 `--keep-expired`가 없으면 제거). 같은 파일을 `--out`으로 줄 때만 갱신하고, 기존 `--out`은 그 밖에는 덮어쓰지 않는다.
- 파일은 같은 디렉터리의 임시 파일에 쓰고 fsync한 뒤 이름을 바꿔 완성한다(모드 0640). 서버는 재시작 없이 새 파일을 읽고, 이전 또는 새 파일 하나만 본다.
- 승인자는 서로 다른 두 명 이상, 검증일은 오늘 이후일 수 없다. 기록은 서버가 쓰는 것과 같은 파서로 확인한 뒤에야 쓴다.

## 6. 도구가 하지 못하는 것

- 파일이 **정말 학교의 공식 시간표인지** 알지 못한다. 그것은 사람의 주장이며, 도구는 출처·승인자·파일 해시 없이는 기록하지 않을 뿐이다.
- 기록은 서명이 아니다. 쓰기 권한이 있으면 거짓 기록이 가능하다.
- 대조한 날 이후의 NEIS 변경만 감지한다. 대조 전부터 NEIS와 공식이 같이 틀린 경우는 알 수 없다.
- 공식 시간표가 늦게 나오면 그 주는 서비스되지 않는다(안내문). 서비스하려는 주마다 대조가 필요하다.
