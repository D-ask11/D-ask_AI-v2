# ADR-010 — school-v1 Corpus Composition and Reproducibility

# 1. Status

```
Decision status: Draft (결정 내용은 2026-10-09 사용자가 승인했다. 이 본문은 2차 검토에서 개정했고 검토 전이다.)
Implementation status: Partially implemented (2026-10-12, 실제 파일과 명령으로 확인). Production 미적용.
                       구현됨: Pilot manifest 바이트 병합(§3.1), Pilot raw 7개 복사(§3.2), scope의 admission-guide,
                               제외 8개(2025학년도 5개 + 보류한 최신 2026 학사일정·학생생활규정·기숙사 안내 3개, §3.5)의 정책 파일·선언(ADR-011),
                               재현성·평가 격리 repo 테스트(§7),
                               C0 동결 입력 검증에서 school-v1 제외(§3.7 아래 "C0 동결 범위").
                       미완료: 아카이브 보관(A0, A2 미달), 저작권·개인정보 검토, 서빙 구성 품질 평가(G5·G6),
                               운영 설정(REQUIRED·핀)과 운영 전환, 보류 문서의 manifest 등록.
```

- **구현 확인 (2026-10-12).** school-v1 `manifest.jsonl`은 9,103 bytes, 14줄이고 앞 4,473바이트가 Pilot manifest와 바이트 동일하다. 정본 `corpus_tools.py validate`는 14건 PASS다. `document_id` 14개는 유일하고, `supersedes` edge는 Pilot의 3개뿐이다. `held/raw/`에는 보류 원본 15개가 그대로 있다. 이 구현은 커밋 `8932471`까지에 있고, 아래 C0 동결 범위 변경은 그 뒤의 작업이다.
- **Updated 2026-10-13 (M7-9A, 최신 2026 학사일정 서빙 보류).** `academic-calendar-2026-0618`을 `POLICY_HOLD`로 제외했다(§3.5). 근거는 M7-6 실제 LLM 평가(30문항×3회)에서 날짜 오답 5건 중 4건이 이 PDF의 월·학기 머리글이 없는 격자 chunk에서 나왔다는 사실이다. 제외는 문서가 틀렸다는 판단이 아니라 서빙 대상이 아니라는 결정이며, 멤버십·원본·`supersedes`는 바뀌지 않는다. 결과: F 6줄, 새 선언(D) SHA-256 `627cfded13575134df9410797714de61596f10b4ebc898dac3f1ee848d1cb82b`, 서빙 8문서/150 chunk(active-only 꺼짐) 또는 5문서/93 chunk(켜짐). **이 변경의 승인은 이를 담은 PR의 리뷰·병합에 한정된다. 운영 배포 승인이 아니며, 이 ADR의 결정 상태(Draft)를 Accepted로 바꾸지도 않는다.** 운영 배포는 NO-GO이고 §3.10의 G2·G5·G6·G7이 열려 있다. 운영 핀을 설정하려는 운영자는 병합된 파일의 D 해시로 그때 별도로 승인해야 한다.
- **Updated 2026-10-13 (통합: 기숙사 TXT·학생생활규정 등록).** manifest가 16문서가 되었다(`dormitory-life-2026` TXT, `student-conduct-rules-20250626` PDF 추가; `corpus-manifest-spec.md`에 `TXT`와 직접 파일 URL 규칙, [ADR-013](ADR-013-txt-source-type-and-parser.md), `TxtParser`). **`POLICY_HOLD`는 셋이다**: 최신 2026 학사일정(M7-9A), 학생생활규정(현행 여부 미확인), 기숙사 안내 `dormitory-life-2026`(공개 서빙 권한 미확인·벌점표 평탄화, [ADR-013](ADR-013-txt-source-type-and-parser.md) §8). 기숙사 안내는 원본 TXT와 manifest 등록을 유지하되 서빙하지 않는다. 결과: F 8줄, 선언(D) SHA-256 `85f3c74ac510189415a899bc1e96c2984f25a59bc5d0197a12ce3edaa38279a6`, 서빙 8문서/150 chunk(active-only 꺼짐) 또는 5문서/93 chunk(켜짐), `documents=16; excluded=8`. 이 통합의 승인은 이를 담은 PR의 리뷰·병합에 한정되며 운영 배포 승인이 아니고 이 ADR을 Accepted로 바꾸지 않는다. `TXT` enum과 AGENTS.md의 충돌은 계약 정합화로 해소했다(설계 결정과 근거는 ADR-013 §10: TXT는 corpus 전용, 첨부 없는 본문 snapshot의 `source_attachment_name`은 `null`, 기숙사 안내의 `dormitory-life-2026` 레코드도 `null`이며 `POLICY_HOLD`는 그대로).

- **Updated 2026-10-19 (M7-12, 2026학년도 2학기 학점이수 안내 등록).** 보류 중이던 HWPX 1건(`held/raw/9819587`, ADR-012의 `H-HWPX`)을 `curriculum-plan-2026-credit-s2`(`curriculum-plan`, 게시일 2026-09-15, 적용 학년도 2026, `supersedes` null)로 등록했다. 원본은 `raw/9819587/`로 **복사**했고 `held/raw/`의 원본은 그대로다(A3 전에는 이동하지 않는다, §3.8). manifest는 17줄이고 앞 10,421바이트(기존 16줄)는 바이트 그대로다. 제외 파일 F와 선언 D는 바뀌지 않았다: F `c214a939…`, D `85f3c74a…`, 따라서 **운영 핀은 바뀌지 않는다.** 결과: `documents=17; excluded=8`, 서빙 9문서/153 chunk(active-only 꺼짐) 또는 6문서/96 chunk(켜짐, `active=14; superseded=3`). 새 문서의 제목에 "2학기"가 있어 증거 학기 불일치 screen(ADR-014 부록 A)의 대상이 된다. 다른 HOLD·제외 문서와 Golden v1은 바뀌지 않았다. **이 등록의 승인은 이를 담은 변경의 리뷰·병합에 한정되며 운영 배포 승인이 아니다. 이 ADR의 결정 상태(Draft)를 Accepted로 바꾸지도 않고, ADR-012의 상태(Proposed)도 바꾸지 않는다.** `corpus_check`는 이 환경에 `pyhwp`가 없어 기존 HWP 3건이 실패하므로(`CORPUS NOT READY`) HWP 합계(12 chunk)는 이전 측정값을 쓴 계산이다.

- **Updated 2026-11-03 (M7-13, 2026학년도 교과서 목록 등록·서빙 보류).** M7-4에서 공식 게시판(`54793`, 게시물 `9655550`)에서 받은 `[안내용]2026학년도 전학년 교과용도서 목록(20260203).pdf`를 `textbook-list-2026`(topic `textbook-list`, 게시일 2026-03-05, 적용 학년도 2026, `supersedes` null, SHA-256 `f0410859…`)으로 등록했다. 원본은 `raw/9655550/`에 바이트 그대로 두었다. **등록과 동시에 `POLICY_HOLD`로 제외했다**(기존 reason code, enum 추가 없음): 한 쪽 2단 표라 운영 chunk가 학년·학과·과목·교재를 잇지 못하는 사례가 평가에서 확인되었기 때문이다(`evaluation/crawl/m7-final/`). 따라서 M7-12와 달리 F와 D가 바뀌었고 **운영 핀이 바뀐다**(`85f3c74a…` → `a75873ba…`, [deploy/README.md](../../deploy/README.md)). 서빙 집합은 `documents=18; excluded=9`, active-only이면 `active=15; superseded=3; served=6`으로 서빙 문서 수는 그대로다. 정책의 의미와 reason code는 바꾸지 않았다.

- 범위: `school-v1` corpus package를 어떻게 구성하고(Pilot과의 관계), 어떻게 재현·보존하고, 어떤 조건에서 운영 서빙으로 전환할 수 있는가.
- 이 ADR은 `corpus-manifest-spec.md`의 어떤 정의도 바꾸지 않는다. M-series, `supersedes`, M7은 그대로다. `pilot-v0.1`, Golden v1, Benchmark Artifact도 바꾸지 않는다.
- 운영 인덱싱에서 어떤 문서를 빼고 그 정책의 누락·변경을 어떻게 막는가는 [ADR-011](ADR-011-production-index-exclusion-policy.md)이 소유한다. 이 ADR은 그 결과를 소비한다.
- 서빙이 active 문서를 고르는 방식은 [ADR-009](ADR-009-production-corpus-selection.md)가 소유한다.

---

# 2. Context

확인된 사실(2026-10-09, 코드와 파일을 직접 실행해 확인):

| 항목 | 값 |
|---|---|
| `pilot-v0.1` | 7문서, 159 chunk. manifest 4,473 bytes, 7줄, 끝이 개행. git 추적·수정 없음 |
| `school-v1` (커밋 6f69df9) | 7문서, 64 chunk. 보류 원본 15개는 manifest 밖(`held/raw/`) |
| 두 package의 `document_id`·SHA-256 겹침 | 없음 |
| 합친 시험 패키지(Pilot 7 + school-v1 7) | 14문서, 223 chunk. 정본·런타임 validator PASS. active-only 11문서, 166 chunk |
| Golden v1 | Pilot 문서 7개를 **모두** 참조한다 |
| `scripts/corpus_tools.py fetch` (빈 `raw/`에서) | school-v1 7/7, Pilot 7/7 재수집, 디스크 사본과 바이트 동일 |
| 공식 게시글의 `만료날짜` | 등록일 + 3년. 등록 14건 중 가장 이른 만료 2028-03-18 |

- 운영은 `DASK_CORPUS_MANIFEST_PATH` 하나로 package를 고른다. school-v1**만** 가리키면 Pilot 7개(유일한 2026 학사일정, 2027 입학요강, 2026 교육과정, 수강료)가 서빙에서 사라진다.
- 현재 계약에서 manifest 등록은 곧 운영 인덱싱 대상이다. 서빙에서 빼야 하는 문서를 manifest 밖에 두면 corpus 멤버십이 사라지고(AGENTS.md §6), 안에 두면 파서가 읽지 못하는 문서가 서비스 시작을 막는다. 후자는 `check_corpus`로 확인했다.
- `raw/`는 git이 운반하지 않는다. 재현 수단은 공식 URL 재수집과 별도 보존본뿐이다.

---

# 3. Decision

## 3.1 school-v1은 pilot-v0.1의 상위집합이다

```text
school-v1 manifest.jsonl = Pilot manifest.jsonl 의 바이트 (맨 앞, 그대로)
                         + school-v1 레코드
```

**바이트 동일성 규칙.** school-v1 `manifest.jsonl`의 앞 4,473바이트는 `pilot-v0.1/manifest.jsonl` 전체와 **바이트 단위로 같다**(7줄, 마지막 개행 포함, 순서 유지). 줄 단위 비교가 아니라 접두 비교다. 줄 끝 정규화, 공백 정리, 키 순서 변경, 재직렬화는 허용하지 않는다. 2026-10-09 기준 Pilot manifest의 SHA-256은 `43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4`다(참고용 기록. 기준은 Pilot manifest 파일 자체다).

- Pilot 레코드의 모든 필드를 바꾸지 않는다: `document_id`, `topic_slug`, `title`, `source_type`, `source_url`, `source_attachment_name`, `published_at`, `target_academic_year`, `local_path`, `sha256`, `size_bytes`, `supersedes`.
- Pilot manifest 뒤에 school-v1 레코드가 이어진다. school-v1의 기존 7줄은 그 뒤로 옮긴다(내용은 같다).
- `school-v1/corpus-scope.yaml`은 `corpus_version: school-v1`을 가진 별도 파일이다. Pilot 문서를 포함하므로 `in_scope_topics`에 `admission-guide`가 있어야 한다. 구현에서 추가했다(§7). 같은 변경으로, 이 topic을 "재사용 여부 미결정"이라고 적은 주석 한 줄을 지웠다(결정이 내려져 모순이 되었기 때문). `corpus-scope.yaml`의 필드는 spec §3이 소유하며 이 ADR은 바꾸지 않는다.
- Pilot package 자체는 바뀌지 않는다. 평가는 계속 `pilot-v0.1`을 쓴다(§3.7).

## 3.2 Layout과 원본

- Pilot 문서는 자기 레코드의 `local_path`(`raw/<원본 첨부명>`) 그대로 school-v1 `raw/`에 둔다. school-v1 신규 문서는 `raw/<boardSeq>/<원본 첨부명>`이다. 두 형태가 한 `raw/`에 섞여도 M10이 성립함을 시험으로 확인했다.
- M10은 raw 파일과 manifest 레코드의 1:1을 요구한다. Pilot 바이트는 school-v1 `raw/`에 **물리적으로 복사**한다(링크 아님). 복사본은 Pilot 줄의 `sha256`·`size_bytes`로 검증한다. 출처는 `pilot-v0.1/raw/` 복사 또는 공식 URL 재수집 중 하나이며, 어느 쪽이든 같은 검증을 통과해야 한다.

## 3.3 package 간 document_id 동일성

- **같은 `document_id`는 어느 package에서든 같은 레코드(같은 바이트)를 뜻한다.** 다른 내용에 기존 ID를 재사용하지 않는다(M2의 취지).
- spec은 package 간 ID 동일성을 정하지 않는다. 이 ADR은 spec을 바꾸지 않고 **repo 테스트**로 고정한다. 검증 항목:
  1. school-v1 manifest의 `document_id` 집합에서 Pilot ID 7개는 Pilot manifest의 ID와 정확히 같고, 각 ID의 레코드는 Pilot 레코드와 같다(§3.1의 접두 비교가 이를 포함하지만 파싱 비교도 한다).
  2. 합친 manifest 전체에서 `document_id`가 유일하다(M1).
  3. Pilot에 없는 school-v1 레코드는 Pilot ID를 재사용하지 않는다.
- Spec에 넣을지는 `corpus-manifest-spec.md` 소유자의 결정이다.

## 3.4 supersedes 계보 보존

- Pilot 계보(`academic-calendar-2026-0223 <- -0312 <- -0409 <- -0618`)는 §3.1의 바이트 동일성으로 유지되며, 같은 package 안에서 M5·M6이 성립한다.
- **보존 검증:** (a) 합친 manifest에서 Pilot 7개 레코드의 `supersedes` 값이 Pilot manifest와 같다. (b) school-v1 신규 레코드의 `supersedes`는 모두 `null`이다. (c) Pilot 문서를 가리키는 새 edge가 없다. (d) active-only 선택 결과가 Pilot 계보에서 Pilot 단독일 때와 같다(`-0618`만 active, 나머지 3개 superseded).
- school-v1 문서에는 `supersedes`를 새로 쓰지 않는다. 2025학년도 문서와 2026학년도 문서는 연결하지 않는다. 1학기와 2학기 문서도 자동으로 연결하지 않는다.
- 원문을 비교해 직접·전체 대체가 확인되기 전에는 어떤 edge도 추가하지 않는다. 부분 개정, 전임자가 둘인 경우의 표현은 spec 소유자의 결정이며 이 ADR은 정하지 않는다(ADR-009 §7).

## 3.5 초기 운영 범위

신규 2025학년도 문서 5개는 **초기 운영에서 제외**한다. 제외는 ADR-011의 정책으로 표현한다(`STALE_ACADEMIC_YEAR`). manifest의 멤버십과 원본은 유지된다. 이 사유는 문서가 틀렸다는 판단이 아니라 서빙 대상이 아니라는 결정이다.

| document_id | 형식 | chunk |
|---|---|---|
| `offcampus-study-2025` | PDF | 15 |
| `curriculum-plan-2025-credit-0320` | PDF | 10 |
| `curriculum-plan-2025-credit-0522` | HWP | 4 |
| `academic-calendar-2025-0604-summer-construction` | PDF | 2 |
| `academic-calendar-2025-0718-summer-vacation` | HWP | 23 |

| 서빙 구성 | 문서 | chunk |
|---|---|---|
| 정책 적용, active-only 꺼짐 | Pilot 7 + `afterschool-course-2026-s1`·`-s2` = 9 → 최신 학사일정 보류 후 8 → 기숙사 TXT 추가·보류 후 **8** | 169 → 150 → **150** |
| 정책 적용, active-only 켜짐 | 위에서 Pilot 개정본 3개 제외 = 6 → 최신 학사일정 보류 후 5 → 기숙사 TXT 추가·보류 후 **5** | 112 → 93 → **93** |

**Updated 2026-10-13 (M7-9A, 통합).** 위 두 줄의 마지막 값이 현재 구성이다(기숙사 안내 `dormitory-life-2026`(TXT, 10 chunk)과 학생생활규정도 `POLICY_HOLD`라 parse하지 않는다). `academic-calendar-2026-0618`(19 chunk, PDF)는 `POLICY_HOLD`로 제외되어 parse하지 않는다. 체인의 이전 3개 버전(0223·0312·0409)은 이 문서가 대체하므로 active-only가 켜진 상태에서 계속 INACTIVE다 — 제외가 먼저 적용되고 전임자를 되살리지 않는다(ADR-011). **active-only가 꺼지면 이 3개 구버전이 서빙된다**(8문서). `corpus_check`는 두 모드 모두 `CORPUS READY`를 내므로 READY로는 이 오설정을 잡지 못한다. 해제 조건은 격자 구조를 보존하는 추출이 도입되거나 달력 질문 한정 정책이 승인되는 것이다.

두 값은 합친 시험 패키지의 측정치(14문서/223 chunk, active-only 11/166)에서 제외 5개(54 chunk)를 뺀 것이다. 2026-10-12에 정책을 적용한 실제 package에서 `corpus_check`(운영 파서)로 직접 측정해 같은 값(9/169, active-only 6/112)을 확인했고, 정책 파일이 없는 독립 복사본에서 14문서/223 chunk도 다시 측정했다. 이 구성에는 교외체험학습 문서가 없다. 그 주제의 질문은 근거 부족으로 이어지며, 이는 2025학년도 문서를 현행 규정처럼 답하는 것보다 안전하다는 판단이다.

**정책이 적용되지 않으면 이 5개는 서빙된다.** 그래서 §3.9의 게이트가 정책의 적용(필수 선언, 운영 설정, 핀)을 전환 조건으로 요구한다. 2025학년도 문서를 서빙에 포함하는 것은 별도 결정이다.

active-only를 켤지는 운영자 결정이며 이 ADR은 정하지 않는다(ADR-009 §3.3).

## 3.6 보류 문서와 원장

- 보류 15개는 manifest에 넣지 않는다. 원본은 `held/raw/<boardSeq>/<원본 첨부명>`에 보존한다. validator가 읽지 않고, 기존 `.gitignore`의 `raw/` 규칙으로 git에서 제외된다. 보류 사유·해시는 `candidate-survey.md` §8.2가 기록한다.
- **`held.jsonl`(기계가 읽는 원장)과 `corpus_tools.py`의 보류 모드는 구현하지 않는다.** 보류로 결정했다. 결과: 보류 원본은 공식 URL로 재수집할 수 없다(M7 위반 묶음은 `fetch`가 거부한다, 다운로드 0건). 보류 원본의 유일한 보존 수단은 아카이브다(§3.8).
- ADR-011이 구현되면 보류 중 인덱싱 제외 사유인 6개(`H-IDX-2025CAL` 3, `H-SCAN` 2, `H-HWPX` 1)는 manifest에 멤버로 등록하고 제외 정책에 넣을 수 있다. 이는 별도 변경이며 이 ADR이 수행하지 않는다. M7(7개)과 학년도 충돌(2개) 보류는 이 ADR로 풀리지 않는다.
- **Updated 2026-10-12 ([ADR-012](ADR-012-hwpx-parser.md)).** 운영 파서가 HWPX를 읽으므로 `H-HWPX` 1건(`held/raw/9819587/`)은 제외 정책 없이 등록하고 서빙할 수 있다. 등록(원본의 `raw/` 복사, manifest 한 줄, 서빙 수치·보존 해시 갱신)은 ADR-012가 수행하지 않은 별도 변경이며, 위 본문의 "제외 정책에 넣을 수 있다"는 결정 이력으로 남긴다.

## 3.7 평가 경로 분리

- `pilot-v0.1`이 유일한 평가 corpus다. Golden v1, Phase 1·2 benchmark, 모든 Run Manifest의 corpus 경로와 해시는 `pilot-v0.1`에 묶여 있다.
- school-v1은 평가 corpus가 아니다. Golden v1을 school-v1에 대한 **평가 지표로 보고하지 않는다.** candidate pool이 바뀌므로 그 결과를 Pilot 결과와 비교하거나 같은 지표로 보고하지 않는다. §3.10 G5의 진단 실행은 이와 다르며, 그 조건 아래에서만 허용된다.
- 평가 runner는 `load_corpus_package`를 직접 호출하고, ADR-009·ADR-011의 정책에 접근하지 않는다.
- 이를 repo 테스트로 고정한다(§7): 평가 스크립트에 `school-v1` 참조가 없고, Pilot 파일이 바뀌지 않았다. **예외는 하나다.** `scripts/c0_tokenizer_preflight.py`가 아래 pathspec으로 school-v1을 C0 범위 밖이라고 선언한다. 이는 corpus의 사용이 아니며, 테스트는 그 문자열이 정확히 한 번 있을 때만 허용한다.

### C0 동결 범위

- C0 동결 입력 검증(`c0_tokenizer_preflight.validate_revision`)은 `git diff 9faff1d`로 보호 경로 열 곳을 비교한다. 그중 `evaluation/corpus`에 school-v1(커밋 `6f69df9`)이 들어오면서 Stage 2/3의 `FrozenInputTests` 14건이 실패했다. C0 체인은 `evaluation/corpus/pilot-v0.1`만 읽으므로(경로가 코드에 고정됨), 사용자 결정으로 `evaluation/corpus` 전체 보호는 유지하고 `:(exclude)evaluation/corpus/school-v1`만 추가했다. 다른 형제 corpus와 `evaluation/corpus` 바로 아래의 추적 파일은 계속 보호된다.
- C0 기준 커밋 `9faff1d`, 기존 C0 preflight report, Stage 2/3 결과물은 바꾸지 않았다. 구현 파일의 SHA-256이 바뀌었으므로(`c5981112…` → 다른 값) 기존 report는 **이전 구현의 evidence**이며 현재 구현으로 `--verify`를 통과시키려면 report를 새로 만들어야 한다. 이는 **미수행**이다. 상세와 구분 방법은 `README.md`의 "C0 동결 범위와 school-v1"이 기록한다.

## 3.8 재현성과 보존

package는 다음 둘 중 하나로 **검증된 바이트**를 복원할 수 있을 때 재현 가능하다고 본다. 불일치는 fail-closed이며 조용히 고치지 않는다.

1. **공식 URL 재수집 + SHA-256·크기 검증** (`corpus_tools.py fetch`). 등록 문서에만 쓸 수 있다. 공식 게시글의 만료일 이후에도 첨부가 제공되는지는 **미확인**이므로 단독 수단이 아니다.
2. **불변 아카이브**. 절차·해시·접근 권한·검토는 [`evaluation/corpus/school-v1/archive-plan.md`](../../evaluation/corpus/school-v1/archive-plan.md)가 기록한다(초안).

git은 원본 바이트를 운반하지 않는다(`raw/` 규칙). 메타데이터(manifest, scope, survey)는 git이 운반한다(6f69df9).

**보존 상태를 구분한다.** 로컬 아카이브와 외부 보관은 다른 상태다. 정의는 `archive-plan.md` §0이 소유한다.

| 상태 | 의미 | 현재 |
|---|---|---|
| A0 | 원본만 로컬 디스크(`raw/`, `held/raw/`) | **현재** |
| A1 | 같은 머신에 아카이브 생성·검증. 디스크 손실을 막지 못한다 | 도달하지 못함 |
| A2 | 외부 보관 1곳, 복원·검증 통과 | — |
| A3 | 서로 다른 저장소 2곳 이상, 각각 복원·검증 통과 (**외부 보관 완료**) | — |

- 보관 장소가 확정되지 않았다. **A3 전에는 원본을 이동하거나 삭제하지 않는다.** A3 이후에도 삭제는 별도 승인이 필요하다.
- 세션 스크래치패드 같은 임시 위치의 아카이브는 보존 상태에 포함되지 않는다. 해시를 확정하기 위한 것이며 보관본이 아니다.

## 3.9 운영 전환 순서와 롤백

- 이 ADR은 운영 설정을 바꾸지 않는다. 전환은 운영자가 `DASK_CORPUS_MANIFEST_PATH`를 school-v1 package로 바꾸는 별도 행위다.
- **전환 전 게이트 (정책 적용):** 다음이 **모두** 충족되어야 한다.
  1. ADR-011이 구현되어 있다.
  2. school-v1에 `index-exclusions.jsonl`(F)과 `serving-policy.json`(D)이 있고 서로 일치한다.
  3. 운영자가 `DASK_CORPUS_EXCLUSIONS_REQUIRED=true`와 `DASK_CORPUS_SERVING_POLICY_SHA256`(D의 해시)을 설정했다.
  4. preflight 출력이 `serving_policy=enforced; pin=matched`이고 기대한 `excluded=9`(M7-13 이후. 그 전에는 8)와 `served`(§3.5의 8 또는 5에 M7-12의 HWPX 1건을 더한 9 또는 6, M7-13의 교과서 목록은 보류라 그대로)를 보인다. **active-only가 켜진 구성의 합격 값은 `documents=18; excluded=9; active=15; superseded=3; served=6`이며(M7-13 이후), 눈으로 확인한다**(`DASK_CORPUS_ACTIVE_ONLY=true`. 꺼져 있으면 READY인데도 `served=9; superseded=0`이고 구버전 학사일정 3개가 서빙된다).
  5. 시작 후 로그의 `corpus_exclusions_required=true`, `corpus_serving_policy_pinned=true`, `indexed_document_count`를 확인한다.
  이것이 없으면 제외 8개가 서빙된다. ADR-011 §3.13의 잔여 위험(선언·정책 파일이 없고 운영 설정도 없는 package는 legacy와 구별되지 않는다)을 이 절차가 막는다.
- 평가 게이트는 §3.10이 정한다.
- 롤백: `pilot-v0.1` package를 전환 후에도 삭제하지 않고, 환경변수를 되돌려 재시작한다(`deploy/README.md`의 단계별 배포·롤백 절차). 롤백 시 `DASK_CORPUS_EXCLUSIONS_REQUIRED`와 핀도 함께 되돌린다. 그렇지 않으면 Pilot에 대해 ADR-011의 거부(행 5)가 난다.

## 3.10 통합 corpus 서빙 게이트

school-v1을 운영 서빙으로 전환하기 전에 다음을 확인한다. G1~G4는 **구조적** 게이트이고 통과·실패로 판정한다. G5는 **진단**이며 품질 주장이 아니다. G6~G7은 **위험 수용 기록**이다.

| 게이트 | 내용 |
|---|---|
| G1 구조 | school-v1의 정본·런타임 validator PASS. Pilot 접두 바이트 동일성(§3.1), ID 동일성(§3.3), 계보 보존(§3.4) 테스트 통과 |
| G2 정책 | §3.9의 정책 적용 조건 충족 |
| G3 파싱 | 정책이 적용된 상태에서 `corpus_check`가 `CORPUS READY`(서빙 대상이 모두 parse·chunk 통과, 제외 문서는 parse하지 않음) |
| G4 평가 경로 불변 | Pilot manifest·raw, Golden v1, Benchmark Artifact가 git에서 변경 없음. 평가 스크립트에 `school-v1` 참조 없음. 기존 평가 테스트 통과 |
| G5 진단 회귀 | active-only가 **꺼진** 상태에서만 허용. 아래 |
| G6 신규 문서 품질 | 신규 서빙 문서(`afterschool-course-2026-s1`·`-s2`)를 평가할 문항이 없다. 운영자가 "품질 미측정"을 명시적으로 수용했음을 전환 기록에 남긴다 |
| G7 보존·검토 | 보존 상태가 A2 이상이고, `archive-plan.md` §6의 저작권·개인정보 검토가 완료되었거나 미완료 위험을 수용했음을 기록한다 |

**게이트 현황 (2026-10-12, 확인한 사실만).** 운영 전환은 아직 수행하지 않았다.

| 게이트 | 현황 | 근거·남은 일 |
|---|---|---|
| G1 구조 | 충족 | `corpus_tools.py validate` 18건 PASS(M7-13 이후; M7-12 이후 17건, 그 전에는 16건), 접두 바이트·ID·계보 테스트 통과 |
| G2 정책 | **미충족** | package 쪽(F, D)은 있다. 운영 설정(`REQUIRED=true`, 핀)은 적용하지 않았다. 환경변수를 준 예행에서만 `pin=matched; excluded=8; served=8`(active-only 5)를 확인했다(2026-10-13). 현재 운영 release는 정책·active-only 코드 자체가 없다 |
| G3 파싱 | 충족 | 정책 적용 `corpus_check`가 두 모드에서 `CORPUS READY`(제외 8개는 parse하지 않음) |
| G4 평가 경로 불변 | 충족(로컬) | Pilot manifest·Golden v1·Benchmark Artifact·기존 C0 report 변경 없음. CI와 같은 명령 `unittest discover -s tests`가 로컬에서 통과(C0 동결 범위 변경 포함). PR CI 실행은 확인하지 못했다 |
| G5 진단 회귀 | **미수행** | 설계되지 않았다 |
| G6 신규 문서 품질 | **미수용** | 운영자의 "품질 미측정" 수용 기록이 없다 |
| G7 보존·검토 | **미충족** | 보존 상태 A0(A2 미달). 저작권·개인정보 검토 미완료(`archive-plan.md` §6) |

**G5 진단 회귀.** 정책이 적용되고 active-only가 꺼진 서빙 구성에서 Golden v1의 15개 문항을 프로덕션 검색으로 실행해, (a) 모든 문항의 evidence 문서가 서빙 대상에 있는지(구조 확인), (b) 서비스 `top_k`에서의 검색 결과를 **진단값**으로 기록한다.
- 이것은 Pilot 7문서에 2개 문서가 더해진 효과(희석)를 보는 회귀 신호이며 benchmark 결과가 아니다. 결과에 `school-v1-diagnostic` 표식을 붙이고, Benchmark Artifact 경로 밖에 저장하며, Phase 1·2 결과와 비교하거나 합치지 않는다.
- active-only가 켜진 구성에서는 하지 않는다. Golden v1의 evidence 문서 일부가 superseded 문서라서 구성 자체로 문항이 사라진다(ADR-009 §4).
- G5의 실행 방법은 구현 단계에서 따로 설계한다. 이 ADR은 허용 조건과 해석의 한계만 정한다.
- G5는 신규 서빙 문서의 품질을 말해 주지 않는다(G6). 그 문항은 `golden-dataset-spec.md`가 소유하는 의미를 따라 만들어야 하며 이 ADR이 만들지 않는다.

---

# 4. Consequences

## 4.1 얻는 것

- 전환해도 Pilot 7문서가 유지된다. Golden 앵커와 `supersedes` 계보가 바뀌지 않는다.
- 합친 package가 단일 manifest라서 로더·validator·preflight를 바꾸지 않아도 된다.
- 멤버십과 서빙 대상이 분리된다(ADR-011).
- 재현성이 두 갈래(재수집, 아카이브)이고, 보존 상태(A0~A3)가 구분된다.
- 운영 전환 조건이 정책 적용과 평가 게이트로 명시된다.

## 4.2 비용과 알려진 한계

- **레코드 복사본이 둘이다.** Pilot 바이트가 Pilot manifest와 school-v1 manifest에 있다. 어긋나지 않게 하는 것은 테스트(§3.1, §3.3, §3.4)뿐이다.
- Pilot 바이트가 두 곳에 있다(물리 복사). 용량은 약 0.9MB다.
- **검색 품질이 측정되지 않았다.** `top_k=5`·candidate_depth 20은 7문서 corpus 기준이다(`config.py` 주석). 서빙 구성은 8문서(또는 5문서)이며, Golden v1은 이 구성을 평가할 수 없다(§3.7). G5는 회귀 신호일 뿐이다.
- 제외된 2025학년도 문서가 속한 주제(교외체험학습, 학점제, 방학 안내)는 서빙에서 비어 있다.
- **현재 보존 상태는 A0이다.** 보류 원본은 `fetch`로 복원할 수 없고, 이 로컬 디스크가 유일한 사본이다.
- 정책이 적용되지 않으면 2025학년도 문서가 서빙된다. 이를 막는 것은 ADR-011의 판정과 §3.9의 절차이며, ADR-011 §3.13의 잔여 위험이 남는다.
- 출결은 등록 문서 0건, 기숙사는 접근 제한으로 수집 미완료다(`candidate-survey.md` §8.5).

---

# 5. Alternatives

| 대안 | 기각 이유 |
|---|---|
| B. 다중 manifest 로더(Pilot과 school-v1을 각각 두고 합쳐 읽음) | 로더·validator·preflight·`corpus_check`를 모두 바꿔야 하고, package 간 M-rule(ID 유일성, supersedes 참조)을 새로 정의해야 한다 |
| C. 별도 합집합 package(`prod-*`)를 만들고 school-v1은 수집용으로 남김 | 같은 레코드의 복사본이 두 군데 더 생기고, package가 셋이 된다 |
| 기존 `pilot-v0.1`에 school-v1 레코드를 추가 | Pilot은 평가 corpus로 고정되어 있다. 금지 |
| Pilot 레코드를 줄 단위로 동등 비교 | 개행·직렬화 차이를 놓친다. 바이트 접두 비교가 더 엄격하다 |
| `raw/`를 git에 포함 | `raw/`를 제외하는 저장소 결정에 반한다. 공식 자료의 재배포·개인정보 검토가 끝나지 않았다 |
| `held.jsonl` 원장과 도구 확장 | 보류로 결정했다. §3.6 |
| 로컬 아카이브를 보관 완료로 간주 | 같은 디스크 손실을 막지 못한다. A1과 A3를 구분한다 |
| Golden v1을 school-v1 평가 지표로 사용 | candidate pool이 바뀌어 Pilot 결과와 비교할 수 없다. active-only에서는 문항이 사라진다 |
| Git LFS·DVC | 새 인프라이고 §3.8의 두 수단으로 충분하다 |

---

# 6. Revisit triggers

- 보류 문서가 풀려 manifest에 들어오거나(`held.jsonl` 필요 여부 포함) 보류가 더 늘 때.
- 보관 장소·책임자·보존 기간이 정해지고 학교 저작권·개인정보 협의 결과가 나왔을 때(`archive-plan.md` §6).
- Pilot `raw/` 7개의 보존 계획이 필요해졌을 때(상위집합 구성이 Pilot 바이트를 복사하므로).
- package 간 `document_id` 동일성을 spec에 넣어야 할 때(소유자 결정).
- school-v1 서빙 구성의 품질을 측정할 평가 세트가 만들어질 때(ADR-009 §7). 그때 G5·G6을 대체한다.
- 2025학년도 문서를 서빙에 포함해야 할 때(과거 시점 질문이 중요해질 때).
- ADR-011 §3.13의 잔여 위험을 설계로 닫아야 할 때.

---

# 7. 예상 구현 변경 범위 (결정이 아님)

이 ADR은 코드를 바꾸지 않는다. 구현 시 변경 범위는 다음과 같다.

| 대상 | 변경 | 현황 (2026-10-12) |
|---|---|---|
| `evaluation/corpus/school-v1/manifest.jsonl` | 맨 앞에 Pilot manifest 바이트(4,473 bytes)를 그대로 두고 기존 school-v1 줄을 그 뒤로 | **구현됨** |
| `evaluation/corpus/school-v1/raw/` | Pilot 7개 바이트 복사, 검증 | **구현됨** (14개 모두 manifest 해시·크기 일치. `raw/`는 git 밖) |
| `evaluation/corpus/school-v1/corpus-scope.yaml` | `admission-guide` 추가 | **구현됨** |
| `evaluation/corpus/school-v1/index-exclusions.jsonl`, `serving-policy.json` | 제외 9개(M7-13 교과서 목록 포함)와 선언(ADR-011) | **구현됨** (선언 SHA-256 `a75873ba50a5200a21ceb72f8f4bc6502c571ec16088fda8b57665ff411445e7`, 참고용 기록. 기준은 파일 자체. 이전 값: M7-13 이전 `85f3c74ac510189415a899bc1e96c2984f25a59bc5d0197a12ce3edaa38279a6`, 기숙사 안내를 서빙하던 F 7줄 `d586a55f41a33f4ab2e6a90a23c675ca7f635a83bd25e34b5aaa998625202cf1`, 학사일정 보류만 있던 시기 `627cfded…`, 보류 전 `5e73cb84db57173800e27d25676199dbdd0bea9e49e9e5fb58f2926185f3ba5f`) |
| 테스트 | (a) school-v1 manifest 앞 4,473바이트가 Pilot manifest와 동일, (b) 합친 package의 정본·런타임 validator 판정 동일, (c) ID 동일성·계보 보존(§3.3, §3.4), (d) 평가 스크립트에 `school-v1` 참조 없음, (e) Pilot 파일 불변 | **구현됨** (`tests_app/test_school_v1_serving_policy.py`. raw가 필요한 7개는 raw가 없으면 skip하고 `DASK_REQUIRE_SCHOOL_V1_RAW=1`이면 실패한다. **CI 워크플로는 `tests_app/` 중 `test_m2_e2e.py`만 실행하므로 이 테스트는 CI에서 실행되지 않는다**) |
| 문서 | `deploy/README.md`(package 전송·검증·롤백, 정책 설정·핀), `m2-service-baseline.md`(corpus 크기 변화, `top_k` 미재측정) | **일부.** 정책 설정·핀은 문서화됨(ADR-011). school-v1 package의 전송·롤백 절차와 `m2-service-baseline.md`의 corpus 크기 변화는 미수행 |
| G5 진단 실행 | 별도 설계. 결과는 Benchmark Artifact 경로 밖 | **미수행** |

구현 중 추가로 바뀐 것(이 ADR의 결정을 바꾸지 않는다): `scripts/c0_tokenizer_preflight.py`(C0 동결 입력 검증의 pathspec에 school-v1 제외 한 줄, §3.7 "C0 동결 범위"), 그 단위 테스트, `README.md`의 C0 절.

변경하지 않은 것: `corpus-manifest-spec.md`, `scripts/corpus_tools.py`, `pilot-v0.1`, Golden v1, Benchmark Artifact, 기존 C0 report, 평가 runner.
