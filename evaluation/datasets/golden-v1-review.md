# Golden v1 — canonical publication review

원문 라벨 검토일: 2026-09-08. Taxonomy 검토일: 2026-09-09.
Taxonomy 시작 revision: `758427c` (PR #14가 반영된 최신 origin/main 확인 후 fast-forward).
Taxonomy 작업 branch: `docs/golden-question-type-taxonomy`. 시작 working tree는 clean이었다.
Schema 검토일: 2026-09-11. PR #15를 포함한 최신 main `7e6b361`에서
`feat/golden-json-schema`를 생성했다. Schema 작업 시작 working tree도 clean이었다.
Canonical publication 검토일: 2026-09-12. Publication 기준 ref는
`df52344887f53c2d03a4de663e23a11686b1cadf`이며 commit, push, PR은 수행하지 않았다.

## 상태와 canonical 계약

[golden-v1.candidates.jsonl](golden-v1.candidates.jsonl)의 **후보 15개**를 전부 최종 검수하고,
동일한 item을 deterministic ID 순서로 [golden-v1.jsonl](golden-v1.jsonl)에 발행했다.
Canonical artifact는 Stage 1 입력으로 사용할 수 있다.

- [Golden Spec §2.1](../../docs/evaluation/golden-dataset-spec.md)은 `question_type`을 학교 업무·정보 영역의 단일 라벨로 정의한다. 15개 후보에 확정 enum을 적용했다.
- question_type taxonomy: **RESOLVED**. [canonical JSON Schema](../schemas/golden-dataset-v1.schema.json): **RESOLVED**. Draft 2020-12와 strict canonical objects를 사용한다.
- [Golden Spec §2.0](../../docs/evaluation/golden-dataset-spec.md)은 non-null/문자열/배열 계약을, §4.2는 1-based physical page 계약을 소유한다. 의도적 metadata extension object는 없으므로 모든 canonical object의 추가 field를 금지한다.
- [golden_tools.py](../../scripts/golden_tools.py)는 JSON parsing → schema → semantic 순서로 검사한다. 구조 오류가 있는 item의 semantic 검사는 NOT_RUN이다. `schema_errors`와 기존 semantic `errors`, 각각의 count를 구분하며 `error_count`는 둘의 합이다.
- 후보 15개 schema validation **PASS**, semantic rule validation **PASS**. 실제 의미·원문 검토의 한계는 아래 기록대로 유지한다.
- Canonical path가 오류 없이 통과하면 `CANONICAL_VALID`, `canonical_valid=true`, exit **0**이다. 미발행 dataset은 기존대로 `PENDING_CANONICAL_PUBLICATION`, exit **2**이며 오류는 exit **1**이다.
- §4.4 locator presence 조건은 schema가 검사한다. V6-B 조건부 note와 V1–V9 관계는 semantic inspector가 소유하며 schema에 중복 구현하지 않는다. 직접 inspect_item 호출의 기존 representation guard는 호환을 위해 남긴다.
- `diagnostic_tags`는 넣지 않았고, answerable/difficulty/K/benchmark 결과는 저장하지 않았다.
- Golden Spec에는 저장 경로 규칙이 없어 사용자 지정 `evaluation/datasets/`를 사용한다. Run Manifest §4의 `evaluation/golden/golden-v1.jsonl`은 example path이며 Golden의 위치를 정하는 계약이 아니다.
- 기존 OQ1~OQ7, Benchmark Plan과 Run Manifest는 수정하지 않았다.

## `question_type` bottom-up 분석과 결정

`question_type`의 목적은 질문이 요구하는 답의 **학교 업무·정보 영역**별로 benchmark
결과를 진단하는 것이다. Retrieval Benchmark Plan §3.5.5의 small-n 제한에 따라 이
slice는 원인 분석용이며 후보 탈락·선정의 독립 근거가 아니다.

15개 후보에서 세 가지 단일 축을 비교했다.

| 설계안 | 15개 적용 결과 | 장점 | 배제 이유 / 위험 |
|---|---|---|---|
| 학교 업무·정보 영역(subject domain) | 학사일정 4, 입학 4, 교육과정 3, 방과후 3, 학생생활 1 | 질문의 주 대상을 기준으로 전부 분류 가능하고 학교 문서가 늘어나도 의미가 안정적이다. 문서 topic과 달리 여러 source를 쓰는 질문도 하나의 의미 영역으로 분류 가능 | 현재 `STUDENT_LIFE`가 1개라 small-n이며, 새 영역은 향후 versioned additive change로 검토 필요 |
| 사용자 의도/의문사 | when/what/how/requirement/compare | 표현이 직관적이고 domain-independent | gd-010은 eligibility와 procedure, gd-006/013은 when과 where를 동시에 요구한다. `what`이 대부분을 흡수하고 한국어 표현에 따라 label이 흔들린다 |
| 답 값·reasoning form | date/quantity/status/procedure/comparison | 답 형태별 생성 진단에는 유용 | gd-006은 date/time/site, gd-008은 duration/cost처럼 복수 값 형태다. TABLE/LIST, temporal, multi-document 같은 기존 축과 섞이기 쉽다 |

첫 번째 안을 채택하고 `OTHER`는 두지 않았다. 현재 15개 모두 다섯 영역에 근거 있게
들어가며 catch-all이 필요하지 않다. 독립적인 두 영역을 한 질문이 동시에 요구하면 enum을
늘리거나 자의적으로 primary를 고르지 않고 item 분리 가능성을 authoring review한다.

| ID | 질문의 의미적 종류 | `question_type` | 다른 field가 소유하는 특성 / 판단 |
|---|---|---|---|
| gd-001 | 최신 학사 개정본의 캠프·퇴소 일정 | `ACADEMIC_SCHEDULE` | temporal hard negative와 TABLE은 별도 field |
| gd-002 | 두 학사 개정본의 일정 비교 | `ACADEMIC_SCHEDULE` | 비교·multi-document AND를 type으로 중복 저장하지 않음 |
| gd-003 | 최초 학사일정의 시험 일정 | `ACADEMIC_SCHEDULE` | 과거 scope와 temporal conflict는 별도 field |
| gd-004 | 특정 개정본의 캠프 일정 | `ACADEMIC_SCHEDULE` | 날짜 답과 TABLE은 type 기준이 아님 |
| gd-005 | 신입생 최종 합격 발표일 | `ADMISSION` | 학사일정도 alternative evidence지만 답의 대상은 입학 결과 |
| gd-006 | 합격 발표 일시·확인 방법 | `ADMISSION` | 날짜·시각·사이트 복수 속성 및 partial은 별도 구조 |
| gd-007 | 정규 교과 학점·학기 배정 | `CURRICULUM` | 수치 답과 TABLE은 type 기준이 아님 |
| gd-008 | 방과후 강좌 시간·수강료 | `AFTERSCHOOL_PROGRAM` | duration/cost 복수 값과 LIST는 별도 축 |
| gd-009 | 방과후 프로그램 운영 상태 | `AFTERSCHOOL_PROGRAM` | status 답과 PROSE는 별도 축 |
| gd-010 | 방과후 자유수강권 자격·신청 | `AFTERSCHOOL_PROGRAM` | eligibility+procedure지만 한 지원제도가 주 대상; unanswerable/partial은 파생·별도 field |
| gd-011 | 기숙사 생활 규칙 | `STUDENT_LIFE` | unanswerable/partial은 type이 아님 |
| gd-012 | 입학 서류 제출 방법 | `ADMISSION` | procedure와 LIST는 별도 축 |
| gd-013 | 입학 전 오리엔테이션 일시·장소 | `ADMISSION` | 사건 속성이 복수여도 입학 관련 행사가 단일 주 대상 |
| gd-014 | 2027 입학생 정규 교과 학점 | `CURRICULUM` | unanswerable 및 temporal hard negative는 별도 field |
| gd-015 | 정규 공통과정 학점·학기 배정 | `CURRICULUM` | 수치 답과 non-temporal hard negative는 별도 field |

이 결정 당시에는 canonical Golden v1 artifact가 아직 발행되지 않았고, 기존에 예약된 field의
첫 authoring 계약으로서 minimal sufficiency·OR/AND·answerability 등 core semantics도 바꾸지
않으므로 major version bump가 필요하지 않다. 향후 label 의미 변경·분할·병합은 annotation
semantics 변경으로 취급한다.

## 원본 확인과 재현 범위

Corpus: `evaluation/corpus/pilot-v0.1`의 PDF 6개와 HWP 1개, raw 7개/manifest 7개.
기존 corpus validator로 경로, byte size, SHA-256과 참조 관계를 재검증했다.
기존 validator가 metadata의 원문 진실성이나 과거 document_id 불변성까지 증명하는 것은 아니다.
이번 작업에서는 manifest metadata를 수정하거나 공식 사이트의 현재 최신성을 재확인하지 않았다.
모든 질문은 보존된 corpus/명시된 문서 버전에 한정한다.

학사일정 direct chain은 다음과 같다(화살표는 old → new).

`academic-calendar-2026-0223 → academic-calendar-2026-0312 → academic-calendar-2026-0409 → academic-calendar-2026-0618`

`0312`는 개정본 날짜이며 해당 manifest 게시일은 `2026-03-16`이다.
`0409`의 게시일은 `2026-04-10`이다. revision과 publication date를 혼동하지 않았다.

| 원본 | 확인 방법 | 범위 / 한계 |
|---|---|---|
| 학사일정 4개 | Poppler 22.02.0 `pdftotext -layout`, `pdftoppm -scale-to 1700 -png` | 각 2쪽 모두 페이지 이미지로 확인. 7월 및 11월의 행·열과 revision 차이를 직접 대조 |
| 2026 교육과정 편성표(안) | 같은 Poppler 도구 | 3쪽 모두 이미지 확인. 학과·학년·학기별 배정과 (안)이라는 상태를 보존 |
| 2027 입학요강 | 같은 Poppler 도구 | PDF 23쪽 전체 텍스트 확인. 라벨에 사용한 PDF 3·7·13·14·23쪽 및 건강검진 안내 22쪽을 이미지로 대조 |
| 방과후 HWP | olefile로 stream 목록/PrvText 확인, pyhwp 0.1b15 `hwp5proc models --json` | BodyText/Section0의 ParaText 전체 확인. PrvText는 환불 규정 중간에서 잘림. hwp5txt는 `<표>`만 반환하여 본문 확인 도구로 사용하지 않음. LibreOffice는 원본 로드 실패. 페이지/시각적 표 배치는 미확인 |

원본은 그대로 보존했다. 텍스트·PNG와 pyhwp용 가상환경은 `/tmp/dask-golden-dPzvGy/`에만 생성했다.
이는 라벨링 보조 도구 사용이며 P0/parser 채택이나 HWP benchmark 지원 검증을 뜻하지 않는다.
HWP 인용은 명확한 본문 문단/번호 목록만 사용하고 page를 생략했다. HWP 표 셀의 관계를 요구하는 문항은 보류했다.

pyhwp 0.1b15 실행에는 환경의 `six` 모듈이 추가로 필요했다. 이번 환경에서는 `PYTHONPATH=/usr/lib/python3/dist-packages`를 사용했다.
[pyhwp 원 프로젝트](https://github.com/mete0r/pyhwp)의 모델 분석 기능으로 ParaText text chunk만 읽었으며 parser offset/record number를 Golden canonical anchor로 저장하지 않았다.

PDF `page`는 이 후보 배치에서 표지를 포함한 1-based physical page다. 입학요강은 인쇄 쪽수보다 2 크므로 semantic_note에 둘 다 적었다.
이 배치의 page 표현은 이번에 확정한 Golden Spec §4.2의 1-based physical page 계약과 일치한다. page 미확인 source는 필드를 생략하며 문자열/명시적 null은 허용하지 않는다.

검토한 byte identity:

- corpus manifest SHA-256: `43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4`
- candidate JSONL SHA-256: `99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32`
- canonical JSONL SHA-256: `99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32`
- 각 raw SHA-256은 변경하지 않은 corpus manifest에 기록되어 있다.

Publication freeze:

- dataset version: `golden-v1`
- item count: 15
- schema: `evaluation/schemas/golden-dataset-v1.schema.json`
- corpus version: `pilot-v0.1`
- source candidate SHA-256: `99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32`
- publication 기준 ref: `df52344887f53c2d03a4de663e23a11686b1cadf`

## Item별 원문 검토와 판단

아래는 작성 에이전트의 원문 대조 결과다. 독립적인 사람 리뷰나 공식 v1 승인을 받았다는 의미가 아니다.
단일-document group은 그 문서를 제거하면 해당 group의 모든 답 근거가 사라진다.
같은 문서의 여러 페이지를 alternative group으로 부풀리지 않았다.

| ID | 질문 / 확인한 답 | 근거와 역할 판단 |
|---|---|---|
| gd-001 | 최신 corpus 개정본의 캠프·퇴소일: 7/23 | 0618 p1 7월 23일 셀. 0409·0312 p1은 7/24이므로 실제 값이 충돌하는 temporal hard negative |
| gd-002 | 변경 전후 비교: 0409는 7/24, 0618은 7/23 | 두 p1이 AND. 어느 하나를 빼면 다른 버전의 날짜를 확인할 수 없다. 과거본도 query가 요구하는 support이므로 hard negative나 partial로 중복 저장하지 않음 |
| gd-003 | 0223 최초본 중간고사: 4/30·5/1 | 0223 p1의 두 달 열 확인. 0618 p1의 4/29·4/30은 과거 계획 질문의 temporal hard negative. 새 문서도 과거 scope에서는 부적합할 수 있음 |
| gd-004 | 0312 희망인재소양캠프: 7/2·7/3 | 0312 p1의 두 날짜. 후속본과 값이 같다는 이유로 명시된 과거본 scope를 넓히지 않음 |
| gd-005 | 최종 합격자 발표 날짜: 11/4 | 최신 달력 0618 p2와 요강 PDF p13(인쇄11)이 각각 단독 sufficient: `{calendar} OR {admission}`. 날짜만 묻도록 제한. 달력은 10/30 2차전형 이후 11/4 신입생 합격자 발표로 표시. 0223 p2는 11/5여서 temporal hard negative |
| gd-006 | 발표 날짜·시각·사이트: 11/4 10:00, 원서접수 사이트 | 요강 PDF p13만 sufficient. 0618 p2는 동일 행사 날짜를 알려주지만 시각/사이트가 없어 partial. gd-005와 query의 요구 정보가 달라 그룹 구조도 달라짐 |
| gd-007 | 인공지능 모델링: 14학점, 3학년 8·6 | 교육과정 p2 인공지능소프트웨어과 행과 3학년 두 열 확인; p3 영역별 합계도 일치. 동일 document 하나로 기록. (안)을 확정본으로 바꾸지 않음 |
| gd-008 | 방과후 1강좌: 30시간, 30,000원 | HWP 번호 목록 1번을 본문/미리보기로 대조. LIST quote, 페이지 미지정 |
| gd-009 | 방과후 프로그램: 모두 마무리됨 | HWP 도입 문단의 완결된 서술문을 인용(PROSE). 바깥 레이아웃이 표여도 근거는 서술 문장 |
| gd-010 | 자유수강권 소득 기준/신청 절차: 확인 불가 | HWP 2번은 무료 수강 사실만 제공하여 partial. 7개 문서의 확인 가능한 본문에 소득 기준/신청 절차 없음. 다른 교육청의 통상 규칙을 보충하지 않음 |
| gd-011 | 기숙사 평일 소등 시각: 확인 불가 | 요강 PDF p14(인쇄12)는 전교생 기숙사 생활을 알려주는 partial. 학사일정에는 귀가·퇴소일, 요강에는 생활 안내 예정이 있으나 소등 시각 없음. 기숙사 정보 전체가 없다고 주장하지 않음 |
| gd-012 | 서류 제출: 등기우편 또는 방문 | 요강 PDF p7(인쇄5), 제출 방법 2)의 LIST quote. 인터넷 원서 입력과 구분 |
| gd-013 | 오리엔테이션: 13:00~15:30, 새롬홀 창의관1층 | 요강 PDF p23(인쇄21) 상단 1·2번 LIST. 학교 사정에 따른 변경 가능 문구 유지 |
| gd-014 | 2027 입학생 인공지능 모델링 학점: 확인 불가 | 2027 요강 PDF p3은 학과만 알려주는 partial. 교육과정 문서는 제목·적용 학년도가 2026 입학생이라 temporal hard negative. 14학점을 2027에 옮기지 않음 |
| gd-015 | 정규 공통 프로그래밍: 5학점, 1학년1학기 | 교육과정 p2의 공통과정 행. 코딩 강좌가 있는 HWP는 방과후 시간/수강료 문서로 정규 교과 학점과 scope가 달라 non-temporal hard negative |

원문의 모순도 보존했다. 입학요강 PDF p13의 건강검진 시작일은 `2026.11.07.(금)`으로 적혀 있다.
그 날짜/요일은 이번 정답으로 사용하지 않았고 임의 교정하지 않았다. HWP 본문 하단 일자 `2026.7.9`와 게시 metadata `2026-07-10`도 구별하여 manifest를 바꾸지 않았다.

## Coverage와 남은 범위

- item 15개: derived answerable 12개, unanswerable 3개(gd-010/011/014).
- sufficient evidence entry 14개: TABLE 10, LIST 3, PROSE 1. 문항 수와 evidence entry 수를 혼동하지 않는다.
- TABLE-no-quote sufficient entry 10개. Partial TABLE-no-quote 2개도 별도 유지한다. 모두 quote-dependent diagnostic에서 N/A이지 miss가 아니다.
- temporal hard-negative entry 5개(4개 질문), non-temporal entry 1개.
- partial 포함 질문 4개: answerable+partial 1개(gd-006), unanswerable+partial 3개.
- multi-document AND 1개(gd-002), alternative singleton OR 1개(gd-005).
- gd-005에서 singleton group 하나만 검색되는 경우 `Sufficiency = true`, `Document Recall = 1/2`가 되어 metric divergence 후보 구조를 제공한다. 실제 benchmark run 실측은 아직 수행하지 않았다.
- 모든 7개 corpus document가 최소 하나의 evidence/negative 역할로 참조되며 sufficient 역할로도 한 번 이상 등장한다.

이것은 coverage 예시를 확보한 첫 배치다. 표본 수가 통계적으로 충분하거나 topic별 균형이 확보됐다는 주장은 하지 않는다.
Multi-group은 singleton 대안 1개뿐이며 `{A,B} OR {C}` 또는 inter-group shared-document 같은 복합 실제 사례는 아직 확보하지 못했다.
이번 질문들은 날짜·버전을 명시하므로 `query_temporal_resolution=false`다. 상대 날짜 해석 사례는 추가하지 않았다.
HWP TABLE 시각 검증, 독립적인 PROSE 문항 확대, 사람의 별도 라벨 검토도 남아 있다.
급식/시간표/NEIS lookup 질문으로 unanswerable 개수를 채우지 않았다.

## V1–V9 검사 범위와 실제 결과

| 규칙 | 자동 검사 | 이 배치의 원문 기반 검토 / 한계 |
|---|---|---|
| V1 | strict subset group 검출: 오류 0 | gd-002는 두 버전 모두 필요. 단일 문서 및 gd-005의 각 singleton은 독립 충분. 실제 최소성은 코드만으로 증명하지 않음 |
| V2 | document-set duplicate 검출: 오류 0 | 같은 문서의 다른 page를 대안으로 만들지 않음 |
| V3 | answerable 저장 금지, empty group 방지, K-free predicate 테스트 | 12 true / 3 false 파생. unanswerable의 corpus 내 부재는 원문 검토에 의존 |
| V4 | S∩H 검출: 오류 0 | 비교 질문에서는 이전 revision도 support로 취급 |
| V5 | S∩P 검출: 오류 0 | AND 구성원의 일부를 partial에 중복 기록하지 않음 |
| V6 | non-temporal note 누락 검사: 오류 0. Temporal 5개는 모두 WARNING | metadata anchor는 있으나 자연어 query scope를 기계적으로 확인하는 규칙이 미정이므로 자동 PASS를 만들지 않음. 위 item별 변경 값/대상 학년도 대조로 작성자가 justification 확인 |
| V7 | TABLE-no-quote entry 12개 N/A, quote 존재 entry 6개는 source-text exact match | sufficient 10 / partial 2 N/A. 표의 의미를 텍스트 매칭으로 판정하지 않고 원본 이미지로 대조. HWP는 시각 page 미확인 |
| V8 | 세 역할 pairwise intersection: 오류 0 | 같은 문서가 한 질문에서 역할을 바꾸지 않음 |
| V9 | group/partial/negative 내부 중복: 오류 0 | inter-group sharing 허용은 synthetic fixture 테스트로 확인. 실제 해당 형태는 미확보 |

정규화(NFC+whitespace) 후 quote 6개는 reviewer-provided extraction에서 모두 일치했다. 이것은 추출 텍스트 대조이며 자동 source authenticity/semantic proof가 아니다.
해당 PDF page도 추출물 page count 범위 안이고, 사용한 표의 위치는 위 이미지 검토로 확인했다.
Inspector의 `REVIEW_REQUIRED`는 사람 판단을 자동 PASS로 가장하지 않기 위해 유지한다. 이 Markdown이 별도 원문 검토 기록이다.

## Warning 최종 판정

- V6-A WARNING 5건(gd-001 2건, gd-003, gd-005, gd-014)은 모두 non-blocking이다. 질문의 명시적 문서 버전 또는 적용 학년도, manifest의 direct supersession chain/`target_academic_year`, item별 실제 변경 값을 함께 대조해 temporal conflict를 확인했다. 기계적으로 PASS로 승격하지 않았다.
- TABLE-no-quote 12건의 V7 N/A는 §4.4에 따른 허용 상태다. `semantic_note`와 원본 표의 행·열 관계 검토가 존재하므로 miss나 blocker가 아니다.
- locator `REVIEW_REQUIRED`는 원본 의미·위치 판단을 자동화하지 않는 inspector 계약이다. PDF page/표는 기존 이미지 대조 기록으로, quote 6건은 정규화 exact match 기록으로 확인됐다.
- HWP pagination과 시각적 표 셀 관계는 미확인 상태를 유지한다. 발행 item은 page를 저장하지 않고 명확한 본문/번호 목록 quote만 사용하므로 현재 15개에는 blocker가 아니다.
- 독립적인 별도 사람 리뷰와 추가 coverage는 향후 품질 과제이며, 현재 item의 source/candidate 충돌을 뜻하지 않는다.

따라서 unresolved ERROR와 publication blocker는 없다. WARNING을 제거하거나 새 semantic policy를 만들지 않고 발행했다.

## 실행 명령과 결과

```bash
python3 -m unittest discover -s tests -p 'test*.py' -v
python3 scripts/corpus_tools.py --corpus evaluation/corpus/pilot-v0.1 validate
python3 scripts/golden_tools.py \
  --dataset evaluation/datasets/golden-v1.jsonl \
  --corpus evaluation/corpus/pilot-v0.1
git diff --check
```

- Unit tests: 27개 PASS.
- 이번 검증은 repository 환경의 Python 3과 jsonschema를 사용했다. Draft 2020-12 meta-schema 검사도 통과했다.
- Corpus: `PASS: 7 manifest records and raw sources verified`.
- Golden JSONL parsing와 확정 규칙 검사: 15 records, 0 errors.
- Golden canonical: schema **PASS**, semantic **PASS**, `CANONICAL_VALID`, `canonical_valid=true`, exit 0.
- Candidate provenance는 schema/semantic **PASS**, `PENDING_CANONICAL_PUBLICATION`, `canonical_valid=false`, exit 2를 유지한다.
- Candidate와 canonical은 byte-for-byte 동일하고 고정 SHA-256 회귀 테스트를 통과한다.
- `git diff --check`: PASS.
- 이번에 새로 만든 YAML fixture는 없다. `semantic-valid.json`은 V-series 테스트용 synthetic fixture이며 schema-valid synthetic item이며 실제 corpus annotation이나 발행된 canonical item이 아니다.
- Invalid fixture는 `tests/test_golden_tools.py`에서 base fixture를 변형하여 구성한다. subset, duplicate, 역할 중복, 필수 locator 누락, dangling document, 빈 group, JSON 중복 key/NaN, 잘못된 page 등을 검사한다.

추출물은 임시 디렉터리에 있으므로 다른 checkout에는 기본 명령의 원문 대조 결과가 포함되지 않는다.
추출 텍스트를 `<document_id>.txt`로 준비한 뒤 `--source-text-dir <directory>`를 추가하면 quote/page 대조를 실행할 수 있다.
PDF 추출에는 `pdftotext -layout <raw.pdf> <document_id>.txt`를 사용했다.
HWP에는 `hwp5proc models --json <raw.hwp> BodyText/Section0`의 `ParaText.content.chunks` 중 문자열만 문단 순으로 사용했다.
이 세션에서는 `--source-text-dir /tmp/dask-golden-dPzvGy/source-text`로 6개 quote의 일치를 확인했다.

## 다음 결정 / 미완료 작업

- [x] Golden Spec owner에서 question_type taxonomy 확정 후 15개 후보에 라벨 적용
- [x] 필드별 JSON Schema 및 page convention 확정, schema validation 구현 및 후보 15개 PASS
- [ ] V6-A의 machine-confirmation 규칙 확정; 지금의 WARNING을 임의 PASS로 변경하지 않음
- [ ] 원문·정답·minimality·unanswerable 판단에 대한 독립 리뷰
- [ ] HWP 시각 layout 확인과 추가 coverage 검토
- [x] 승인된 후보를 `golden-v1.jsonl`로 발행하고 version/hash 고정
- [ ] 이후 별도 작업으로 Stage 1 deterministic sample 생성

question_type과 JSON Schema의 canonical contract blocker는 해소됐고 후보 bytes와 hash는 변경하지 않았다.
V6-A WARNING이나 독립 리뷰·coverage 과제를 자동 PASS로 바꾸지 않은 채 canonical publication을 완료했다.
`canonical_valid=true`이며, 다음 M1 작업은 Stage 1 deterministic sample이다. commit/push/PR과
Stage 1 sample, 모델·P0/C0/S0 선정은 수행하지 않았다.
