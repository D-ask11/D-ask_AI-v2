# 구조화 조회(Structured Lookup) 응답 계약 설계

> **R3(2026-10-20): 급식 구조화 답변 생산 구현됨**(`dask.application.meal_router` · `structured_meal`, 기능 플래그 `DASK_STRUCTURED_LOOKUP_ENABLED` 기본 off; 학사일정은 연결하지 않음). 운영 체크리스트는 맨 끝 §10.
>
> 상태: **승인됨(D-1~D-13, 2026-10-19). R1(읽기 호환)은 구현됨** — `STRUCTURED_ANSWER`의 저장·복원·직렬화, 마이그레이션 0002, 소유 문서 개정(`api-specification.md` §5.4, `System-Architecture.md` §6 · §26 · §30 · §31 · 불변식 31~32), ADR-016 §11. **구조화 답변의 생산(R3 이후)과 질문 라우팅은 구현되지 않았다.** 아래 본문은 설계 시점의 서술이며, 구현에서 확정되어 달라진 점은 이 상자와 §5.1 · §7.2의 "R1 구현 메모"에 적었다.
>
> **MEAL 데이터 계약(2026-10-20)**: 이 문서의 급식 JSON 예시는 설계 시점의 형식 예시이며, `kind: MEAL`의 `status` · `query` · `data` 정본은 `api-specification.md` §5.4.1이다(`query`는 `from`/`to`/`meal_type`, `source.organization`은 학교 이름, 범위 조회의 `data.missing_days` 등 설계 이후 확정된 점이 있다).
>
> R1 구현 메모 — 설계 대비 달라진 점: (1) 스냅샷 테이블에 설계 초안에 없던 컬럼 `schema_version`, `source_organization`, `query`, `cross_check`를 추가했다(응답이 싣는m 모든 필드를 이력에서 잃지 않기 위해). (2) 시작 시 검증이 **정확한 리비전**(0002)을 요구하므로, 이전 바이너리로 되돌리려면 먼저 `alembic downgrade 0001`이 필요하다. (3) `ck_messages_result_type` 하나는 스키마 검증이 부분 문자열로 확인한다. (4) 기능 플래그 `DASK_STRUCTURED_LOOKUP_ENABLED`는 기본 off이고 R1에서는 `true`가 **거부**된다. (5) `query`+`data`는 UTF-8 128 KiB 이하(넘으면 거부). (6) 기존 API는 UTC를 `Z`로 직렬화하므로 `as_of`도 같은 형식이다(위 JSON 예시의 `+00:00`은 설계 시점의 표기).
>
> 근거 시점: 2026-10-19. 백엔드는 이 저장소의 작업 트리, 프런트엔드는 `D-ask11/D-ask_Web-v2` 기본 브랜치를 읽기 전용으로 확인했다(§2, §6).

## 0. 해결하려는 문제

NEIS 급식·학사일정 조회(`dask.structured_lookup`)는 내부 기능으로 구현되어 있고 서비스에 연결되어 있지 않다. 연결하려면 사용자에게 "이 답은 문서 근거가 아니라 NEIS 데이터이며, 마지막으로 확인한 시각은 …이다"를 정식으로 전달할 수 있어야 한다. 그런데 현재 응답 계약은 두 가지 결과만 안다.

```
GROUNDED_ANSWER        citations >= 1   (문서 근거 인용)
INSUFFICIENT_EVIDENCE  citations = 0    (근거 부족 — 정상 결과)
```

결정된 제약(사용자, 2026-10-19):

1. 기존 RAG 응답을 깨뜨리지 않는다.
2. 존재하지 않는 문서를 가짜 citation으로 만들어 `GROUNDED_ANSWER`에 끼워 넣지 않는다.
3. PostgreSQL CHECK 제약 변경은 지금 하지 않는다(승인 전).

## 1. 요약과 권고

| 항목 | 권고 |
|---|---|
| 새 결과 유형 | `STRUCTURED_ANSWER` 추가. `citations`는 **항상 `[]`**. |
| 출처·시각 | 새 최상위 객체 `structured`에 `source`, `as_of`, `freshness`를 싣는다. citation 필드·corpus `source_type` enum은 건드리지 않는다. |
| 본문 호환 | `answer` 본문 끝에 출처·마지막 확인 시각 한 줄을 **항상** 넣는다(구 프런트엔드가 `structured`를 몰라도 출처가 보이도록). |
| 급식 | `OK`/`NO_DATA`/`NOT_YET_PUBLISHED`/`OUT_OF_WINDOW`는 200 `STRUCTURED_ANSWER`. `STALE_REFUSED`/`CACHE_UNAVAILABLE`은 정상 결과가 아니라 **System Failure**(기존 `EXTERNAL_PROVIDER`, 새 오류 코드 없음). |
| 학사일정 | 항목 단위로 `confirmed` 여부를 싣는다. `MATCH`·`ALIAS_MATCH`만 확정. 나머지는 미확정으로 표시하고 확정 일정과 섞지 않는다. |
| DB | 0002 마이그레이션(CHECK 확장 + 신규 스냅샷 테이블)은 **설계만** 한다. 운영은 아직 메모리 저장소이므로 PG 활성화(A-6) 이전에 병합하면 운영 데이터 마이그레이션이 없다. |
| 기존 응답 | `GROUNDED_ANSWER`/`INSUFFICIENT_EVIDENCE` JSON은 **바이트 단위로 불변**(새 키를 추가하지 않는다). 계약 테스트로 고정한다. |
| 배포 | ① 읽기 호환(알 수 없는 유형을 견디는) 릴리스 → ② 프런트엔드 → ③ 기능 플래그로 급식 → ④ 학사일정. 롤백 위험은 §7.3. |

## 2. 현재 계약이 묶여 있는 곳 (확인한 사실)

| # | 위치 | 내용 |
|---|---|---|
| 1 | `docs/product/api-specification.md` §5, §5.3 | `result_type`은 두 값. `GROUNDED_ANSWER`→citations ≥ 1, `INSUFFICIENT_EVIDENCE`→0. §4.8 History도 같은 `result_type`을 싣는다. |
| 2 | `System-Architecture.md` §6, §30, §31, 불변식 18·19·25 | `AssistantResult.result_type`은 두 값. cardinality 소유자는 §30. **System Failure를 도메인 결과로 바꾸는 것은 금지**(불변식 19). |
| 3 | `src/dask/conversation/models.py` `ResultType` | 두 값. `AssistantResult.__post_init__`이 cardinality를 강제한다. 문자열 값은 거부(`TypeError`). |
| 4 | `src/dask/ai/execution.py` `_RESPONSE_FOR_STATUS` | `EvidenceStatus` ↔ `ResponseType` **전단사**. 구조화 조회는 이 경로를 타지 않으므로 확장 대상이 아니다. |
| 5 | `src/dask/application/assistant_result.py` `_RESULT_TYPES` | 새 AI 응답 유형이 오면 **KeyError로 드러나게** 일부러 짜여 있다. |
| 6 | `src/dask/api/v1/schemas.py` `ChatResultType`, `mappers.py` `_RESULT_TYPES` | 외부 enum은 도메인 enum과 별도(§26). `ChatResponse`/`MessageResponse`가 `response_model`로 검증한다. |
| 7 | `migrations/versions/0001…` `ck_messages_result_type` | `result_type IN ('GROUNDED_ANSWER','INSUFFICIENT_EVIDENCE')`. `ck_messages_role_columns`: ASSISTANT는 `result_type IS NOT NULL`. |
| 8 | `infrastructure/persistence/postgres_conversations.py` | `ResultType(row.result_type)`로 복원. 모르는 값이면 `ValueError`→"stored conversation violates its invariants"(복원 실패, 조용히 넘기지 않음). |
| 9 | `infrastructure/persistence/postgres_schema.py` | 스키마 드리프트 검사가 CHECK의 **이름과 `convalidated`만** 비교하고 **식은 비교하지 않는다**. 따라서 CHECK를 바꿔도 드리프트 검사로는 0002 적용 여부를 알 수 없다. |
| 10 | `dask.errors.FailedComponent` | `LLM`, `SEARCH_STORE`, `DATABASE`, `PARSER`, `EXTERNAL_PROVIDER`. `SystemFailure`는 외부에 `INTERNAL_ERROR`(500)로 나간다. |

## 3. 검토한 대안

| 대안 | 판정 | 이유 |
|---|---|---|
| A. `GROUNDED_ANSWER` + NEIS를 `source_type: "NEIS"` 의사 citation으로 | **기각** | 존재하지 않는 문서를 인용해 계약을 우회한다. `source_type`은 corpus enum(corpus-manifest-spec 소유)이며 `location`·`excerpt` 의미도 어긋난다. 사용자가 명시적으로 금지했다. |
| B. 조회 결과가 없거나 낡으면 `INSUFFICIENT_EVIDENCE` | **기각** | "문서 근거 부족"과 "NEIS 데이터 없음/장애"는 다른 사실이다. 장애를 정상 결과로 바꾸는 것은 불변식 19 위반이다. |
| C. 채팅과 별개의 조회 엔드포인트(`GET /api/v1/lookups/...`)만 제공 | **보류(보완안)** | 계약 변경이 가장 작다. 그러나 질문 처리 파이프라인에 연결된 대화 기록·owner 격리·turn 멱등성(NFR-R03)을 얻지 못한다. 캘린더 위젯 같은 별도 UI에는 후속으로 적합. |
| D. `STRUCTURED_ANSWER` 신설 | **권고** | 기존 두 유형의 의미를 바꾸지 않고, 출처·시각을 1급 필드로 표현하며, 대화 기록에 그대로 남는다. |

## 4. 제안 설계

### 4.1 개념

- `result_type = "STRUCTURED_ANSWER"`: 문서 검색이 아니라 구조화 데이터 조회로 만든 답.
- `citations`는 **항상 빈 배열**. 출처는 citation이 아니라 `structured.source`에 있다.
- 답변 본문은 **결정론적 템플릿**으로 만든다(LLM 호출 없음). 환각 불가, 유료 API 비용 없음, 같은 입력이면 같은 출력.
- 조회 결과를 만드는 곳은 Application 계층의 별도 경로다. `AIExecutionResult`/`ResponseResult`와 `AIPipeline`은 **수정하지 않는다**(Phase 1 동결 대조군 보호). 질문 분류가 불확실하면 기존 RAG 경로로 넘긴다(추측하지 않음).

### 4.2 응답 JSON 변경 전후

아래 값은 **형식 예시**다. 메뉴·게시 날짜는 일부를 생략하거나 가정했으며 실제 NEIS 값과 다를 수 있다. 필드 구성과 의미만 계약 후보다.

**변경 전·후 모두 동일 (기존 유형은 바이트 단위 불변)**

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "제공된 학교 문서에서 이 질문에 답할 근거를 찾지 못했습니다.",
  "result_type": "INSUFFICIENT_EVIDENCE",
  "citations": []
}
```

**변경 후 — 급식 `OK` (`POST /api/v1/chat` 200)**

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "오늘(2026-10-19 월) 급식입니다.\n\n[조식] 갈릭버터볶음밥, 김치부대볶음, 돌김자반, 아몬드후레이크/첵스초코, 미니사과\n[중식] 흑미밥, 돼지고기짜글이, 캐릭터찐빵\n[석식] …\n\n알레르기 번호는 NEIS 표기 그대로이며, 정확한 정보는 학교 공지를 확인해 주세요.\n출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)",
  "result_type": "STRUCTURED_ANSWER",
  "citations": [],
  "structured": {
    "schema_version": 1,
    "kind": "MEAL",
    "status": "OK",
    "source": {
      "kind": "NEIS_OPENAPI",
      "name": "NEIS 교육정보 개방 포털 급식식단정보",
      "organization": "대덕소프트웨어마이스터고등학교"
    },
    "as_of": "2026-10-19T06:00:00.000000+00:00",
    "freshness": "FRESH",
    "query": { "from": "2026-10-19", "to": "2026-10-19", "meal_type": null },
    "data": {
      "meals": [
        {
          "date": "2026-10-19",
          "meal_type": "조식",
          "dishes": [
            { "name": "갈릭버터볶음밥", "allergens": [1, 2, 5, 6, 10, 13, 15, 16, 18] },
            { "name": "미니사과", "allergens": [] }
          ],
          "calories": "1167.9 Kcal"
        }
      ]
    }
  }
}
```

**변경 후 — 급식 `NOT_YET_PUBLISHED`**

```json
{
  "conversation_id": "conv_…",
  "answer": "2026-11-09(월)의 급식은 아직 NEIS에 게시되지 않았습니다. 확인 가능한 마지막 날짜는 2026-10-26(월)입니다.\n출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)",
  "result_type": "STRUCTURED_ANSWER",
  "citations": [],
  "structured": {
    "schema_version": 1,
    "kind": "MEAL",
    "status": "NOT_YET_PUBLISHED",
    "source": { "kind": "NEIS_OPENAPI", "name": "NEIS 교육정보 개방 포털 급식식단정보", "organization": "대덕소프트웨어마이스터고등학교" },
    "as_of": "2026-10-19T06:00:00.000000+00:00",
    "freshness": "FRESH",
    "query": { "from": "2026-11-09", "to": "2026-11-09", "meal_type": null },
    "data": { "published_through": "2026-10-26" }
  }
}
```

**변경 후 — 학사일정, 일부 미확정 (`2026-10-30` 질문)**

```json
{
  "conversation_id": "conv_…",
  "answer": "2026-10-30(금)의 확정된 일정: 신입생 2차전형, 재량휴업일.\n출처: NEIS 교육정보 개방 포털(학사일정)과 학교 공식 연간 학사일정(2026.06.18판)이 일치하는 항목 · 마지막 확인 2026-10-19 15:00 (KST)",
  "result_type": "STRUCTURED_ANSWER",
  "citations": [],
  "structured": {
    "schema_version": 1,
    "kind": "SCHEDULE",
    "status": "OK",
    "source": {
      "kind": "NEIS_OPENAPI",
      "name": "NEIS 교육정보 개방 포털 학사일정",
      "organization": "대덕소프트웨어마이스터고등학교",
      "cross_check": { "document_id": "academic-calendar-2026-0618", "sha256": "33dd1be2…", "reference_review": "HUMAN_REVIEWED" }
    },
    "as_of": "2026-10-19T06:00:00.000000+00:00",
    "freshness": "FRESH",
    "query": { "from": "2026-10-30", "to": "2026-10-30", "name": null },
    "data": {
      "items": [
        { "date": "2026-10-30", "name": "신입생 2차전형", "confirmed": true,  "classification": "MATCH" },
        { "date": "2026-10-30", "name": "재량휴업일",     "confirmed": true,  "classification": "MATCH" }
      ],
      "unconfirmed_omitted": 0
    }
  }
}
```

**변경 후 — 학사일정, 미확정 항목에 대한 질문 (`2026-12-03`)**

```json
{
  "answer": "2026-12-03(목) 일정은 확정할 수 없습니다. NEIS에는 '소프트웨어대전참관'이 등록되어 있으나 학교 공식 학사일정(2026.06.18판)에는 없습니다. 학교 공지를 확인해 주세요.\n출처: …",
  "result_type": "STRUCTURED_ANSWER",
  "citations": [],
  "structured": {
    "kind": "SCHEDULE",
    "status": "UNCONFIRMED",
    "data": {
      "items": [
        { "date": "2026-12-03", "name": "소프트웨어대전참관", "confirmed": false,
          "classification": "NEIS_ONLY", "reason": "NEIS에만 있음" }
      ]
    }
  }
}
```

**History (`GET …/messages`, §4.8)**: 어시스턴트 메시지의 `result_type`·`citations`·`structured`가 위와 같은 규칙으로 저장·복원된다. 기존 유형의 메시지에는 `structured` 키가 **없다**.

### 4.3 출처와 마지막 갱신 시각 표현

| 필드 | 의미 |
|---|---|
| `structured.source.kind` | `NEIS_OPENAPI`. **corpus `source_type` enum과 별개 값**이며 enum을 넓히지 않는다. |
| `structured.source.name` / `organization` | 사람이 읽을 출처명과 학교. |
| `structured.source.cross_check` | 학사일정만. 교차 검증에 쓴 공식 문서 ID·sha256과 기준 데이터의 검수 상태. |
| `structured.as_of` | **마지막 성공 수집 시각**(`last_success_at`). 마지막 시도·변경 시각이 아니다. 기존 API 관례대로 UTC `+00:00` RFC 3339. |
| `structured.freshness` | `FRESH` / `STALE_WARNING`. (`STALE_REFUSED`·`UNAVAILABLE`은 응답이 아니라 오류다 — §4.4.) |
| 본문 마지막 줄 | `출처: … · 마지막 확인 YYYY-MM-DD HH:MM (KST)` — **항상 포함**. 구 프런트엔드가 `structured`를 몰라도 사용자가 출처와 시각을 본다. `STALE_WARNING`이면 "※ N일 전 데이터입니다" 한 줄을 더한다. |

JSON과 본문의 중복은 의도된 것이다. `structured`는 기계가 읽는 정본이고, 본문 줄은 호환용 표시다. 두 값은 같은 템플릿 입력에서 함께 만들어지므로 어긋날 수 없고, 테스트로 고정한다.

### 4.4 급식 상태 매핑

| 조회 상태 (`DayStatus`) | 결과 | `structured.status` | 사용자에게 |
|---|---|---|---|
| `OK` | 200 `STRUCTURED_ANSWER` | `OK` | 끼니별 메뉴(NEIS가 준 끼니만). `freshness`가 `STALE_WARNING`이면 경고 줄 추가. |
| `NO_DATA` | 200 `STRUCTURED_ANSWER` | `NO_DATA` | "NEIS에 이 날짜의 급식 정보가 없습니다." (사유를 추측하지 않는다.) 학교가 제공하지 않은 끼니를 만들지 않는다. |
| `NOT_YET_PUBLISHED` | 200 `STRUCTURED_ANSWER` | `NOT_YET_PUBLISHED` | "아직 게시되지 않았습니다", `data.published_through`. **`NO_DATA`와 구분**한다. |
| `OUT_OF_WINDOW` | 200 `STRUCTURED_ANSWER` | `OUT_OF_WINDOW` | "조회 가능한 기간(해당 학년도) 밖", `data.window`. |
| `STALE_REFUSED` | **System Failure** | — (응답 아님) | `SystemFailure(EXTERNAL_PROVIDER)` → 500 `INTERNAL_ERROR`, turn `FAILED`, 사용자 질문 보존(§33). 사유는 로그에만(`reason=STALE_REFUSED`, `last_success_at`). |
| `CACHE_UNAVAILABLE` | **System Failure** | — | 위와 같음(`reason=CACHE_UNAVAILABLE`). |

근거: §31은 외부 provider 장애를 도메인 결과로 바꾸지 못하게 한다(불변식 19). 낡아서 거절한 캐시와 없는 캐시는 "NEIS 데이터를 지금 믿고 줄 수 없다"는 **구성요소 실패**이지 사용자 질문의 답이 아니다. 새 `ErrorCode`·새 `FailedComponent`는 만들지 않는다(§8 D-2). 오늘 "급식 없음"으로 답하는 오류는 이 매핑으로 구조적으로 불가능하다.

### 4.5 학사일정 정책

`dask.structured_lookup.schedule_reconciliation`의 분류를 항목(날짜×일정)에 붙인다.

| 분류 | `confirmed` | 처리 |
|---|---|---|
| `MATCH` | `true` | 일반 확정 일정으로 제공. |
| `ALIAS_MATCH` | `true` | 확정으로 제공하되 `data.items[].aliases`에 두 이름을 모두 싣는다. 본문은 NEIS 이름을 쓴다(§8 D-11). |
| `CONFLICT` | `false` | **확정 답변 금지.** 질문이 해당 날짜·행사를 직접 묻는 경우에만 "미확정" 표시와 함께 두 출처의 값을 모두 보여 준다. 방학 시작·종료처럼 경계가 걸린 기간은 **시작/종료일을 계산해 단정하지 않는다**(`boundary_conflict`). |
| `PDF_ONLY` | `false` | 확정하지 않는다. 공식 PDF(전사본)를 사용자에게 근거로 보여 줄지는 별도 승인(§8 D-6). 승인 전에는 "확인 중인 일정"으로만 표시. |
| `NEIS_ONLY` | `false` | 확정하지 않는다. "NEIS에만 등록되어 학교 확인이 필요합니다". |

월·기간 목록은 **확정 항목만** 나열하고, 미확정이 있으면 `data.unconfirmed_omitted`(건수)와 본문 한 줄("확정되지 않은 일정 N건은 제외했습니다")을 둔다. 미확정은 확정 항목 사이에 섞어 나열하지 않는다. `structured.status`: `OK`(확정 항목 응답 가능), `UNCONFIRMED`(질문 대상이 전부 미확정), `NO_DATA`, 그리고 급식과 같은 `NOT_YET_PUBLISHED`·`OUT_OF_WINDOW`; 낡은/없는 캐시는 급식과 동일하게 System Failure다.

전제와 위험:

- 분류는 **수작업 전사한 공식 PDF 기준 데이터**에 의존한다. 이 전사본은 2026-10-19 독립 추출로 PDF 텍스트와 일치함이 확인되었으나(`academic-calendar-2026-transcription-audit.md`) 사람 검수는 아직이다. 검수 상태를 `cross_check.reference_review`로 응답에 노출한다.
- 새 공식 PDF(예: 6/18 이후 변경 공지)가 나오면 기준 데이터를 사람이 갱신해야 한다. 그 사이 NEIS에서 올바르게 바뀐 일정은 `NEIS_ONLY`로 남아 **미확정**으로 처리된다(안전 방향의 실패).
- 분류 산출물은 NEIS 스냅샷 갱신 때마다 같은 기준 데이터로 다시 계산해 스냅샷과 함께 저장한다. 해시가 맞지 않는 분류는 쓰지 않는다.

### 4.6 질문 연결(개요 — 이번 범위 아님)

`ChatUseCase`가 AI 파이프라인 호출 **이전에** 결정론적 라우터를 거친다(규칙 기반, 날짜는 KST). 라우터는 질문을 `SUPPORTED_MEAL` / `UNSUPPORTED_MEAL` / `NOT_MEAL`로 나눈다. 급식 질문이 아니면(`NOT_MEAL`, 급식비 · 점심시간 · 신청 등 행정 질문 포함) 기존 RAG로 넘기고, 급식 질문임이 분명하지만 읽지 못하는 형태(어제 · 다음 주 · 요일 · 날짜 둘 · 날짜 없는 메뉴 요청 등)면 **RAG로 넘기지 않고** 고정 안내문을 `INSUFFICIENT_EVIDENCE`로 답한다(§8 D-9 개정 — R3 통합 테스트 후속). 날짜 해석에 필요한 정보가 부족해도 추측하지 않는다. 라우터는 `original_query`만 본다(맥락화 LLM 호출을 건너뛰어 불필요한 유료 호출을 만들지 않는다). 후속 질문("내일은?")은 첫 구현에서 지원하지 않는다(§8 D-12).

## 5. 변경 지점 (구현 시 — 지금은 변경하지 않음)

| 계층 | 변경 | 비고 |
|---|---|---|
| `api-specification.md` §4.8, §5.3, 새 절(`STRUCTURED_ANSWER`; 현재 §5.4는 "응답에 없는 것"이라 번호는 개정 시 정한다), §10 | `result_type` 값 추가, `structured` 정의, **알 수 없는 `result_type`을 client가 견뎌야 한다**는 규칙 신설 | 소유 문서 개정 — §8 D-3 |
| `System-Architecture.md` §6, §26, §30, 불변식 | `AssistantResult`에 `structured`, 세 번째 결과 유형, cardinality(`STRUCTURED_ANSWER`→citations=0, structured 필수) | 〃 |
| `conversation/models.py` | `ResultType.STRUCTURED_ANSWER`, `StructuredResult`(불변 값, **NEIS를 모르는** 일반 구조: kind/status/source/as_of/freshness/data), `AssistantResult` 불변식 | Conversation은 해석 없이 보존(§6) |
| `application/` | 구조화 경로의 결과 → `AssistantResult` 투영, 라우터, 템플릿 | `AIPipeline`·`AIExecutionResult` 불변 |
| `api/v1/schemas.py`, `mappers.py` | `ChatResultType`에 값 추가, `structured` 모델, **기존 유형은 키 생략**(§1) | 응답 직렬화가 `exclude_none`을 쓰면 기존 `null` 키(`source_uri` 등)가 사라지므로 사용 금지 — 유형별 모델 또는 조건부 직렬화 |
| `infrastructure/persistence/` | 인메모리·PG 저장소가 `structured`를 저장·복원 | PG는 0002 적용 전에는 `STRUCTURED_ANSWER` 저장을 **거부**(fail-closed) |
| `postgres_schema.py` | 신규 테이블·제약 이름을 기대 스키마에 추가 | CHECK 식은 비교하지 않으므로 아래 마커 점검이 필요 |
| 구성 | `DASK_STRUCTURED_LOOKUP`(기능 플래그, 기본 off), 캐시 경로 | 이름은 제안이며 확정 아님 |

### 5.1 DB 영향 (마이그레이션 0002)

> R1 구현 메모: 실제 스키마는 `migrations/versions/0002_structured_result_snapshots.py`다. 아래 SQL은 설계 시점 초안이며, 구현은 `schema_version`, `source_organization`, `query`, `cross_check` 컬럼과 JSON 객체·공백 검사를 더했다. 운영 DB에는 적용하지 않았다.

```sql
-- 1) 결과 유형 확장
ALTER TABLE messages DROP CONSTRAINT ck_messages_result_type;
ALTER TABLE messages ADD CONSTRAINT ck_messages_result_type
    CHECK (result_type IS NULL
           OR result_type IN ('GROUNDED_ANSWER', 'INSUFFICIENT_EVIDENCE', 'STRUCTURED_ANSWER'));

-- 2) 구조화 결과 스냅샷 (citation_snapshots와 같은 원칙: 이력은 원천보다 오래 산다)
CREATE TABLE structured_result_snapshots (
    message_id  TEXT        NOT NULL,
    kind        TEXT        NOT NULL,   -- 공백 아님만 검사. 'MEAL'/'SCHEDULE' 목록을 DB에 박지 않는다
    status      TEXT        NOT NULL,
    source_kind TEXT        NOT NULL,
    source_name TEXT        NOT NULL,
    as_of       TIMESTAMPTZ NOT NULL,
    freshness   TEXT        NOT NULL,
    payload     JSONB       NOT NULL,   -- kind별 data. 형식 검증은 도메인
    owner_role  TEXT GENERATED ALWAYS AS ('ASSISTANT') STORED,
    CONSTRAINT pk_structured_result_snapshots PRIMARY KEY (message_id),
    CONSTRAINT fk_structured_result_snapshots_message FOREIGN KEY (message_id, owner_role)
        REFERENCES messages (message_id, role) ON DELETE CASCADE
    -- + not-blank 검사 (0001 관례)
);
```

- `ck_messages_role_columns`는 영향 없음(ASSISTANT는 이미 `result_type IS NOT NULL`).
- **행 수준 cardinality는 CHECK로 표현할 수 없다**(0001이 citation에 대해 이미 밝힌 한계와 같다): `STRUCTURED_ANSWER` ⇒ 스냅샷 정확히 1개·citation 0개, 다른 유형 ⇒ 스냅샷 0개. `complete_turn`의 단일 트랜잭션과 복원 시 `AssistantResult` 재검증이 지킨다.
- `kind`/`status` 값 목록을 CHECK에 넣지 않는 이유: 기능이 늘 때마다 마이그레이션을 만들지 않기 위함이다. 값 검증은 도메인이 맡는다.
- **드리프트 검사의 맹점**: `postgres_schema.py`는 CHECK 식을 비교하지 않는다. 따라서 "DB가 0002인가"는 CHECK로 알 수 없다. 구조화 기능을 켜는 시작 점검(preflight)은 **Alembic 리비전 마커가 0002 이상**인지와 신규 테이블 존재를 반드시 확인하고, 아니면 기동을 거부해야 한다.
- 새 CHECK를 `NOT VALID`로 만들면 드리프트 검사가 `convalidated`를 비교하므로 실패한다. 이 규모(베타 5~10명)에서는 `ADD CONSTRAINT … CHECK`(검증 포함)의 일시적 테이블 잠금이 문제되지 않는다.
- **다운그레이드**: `STRUCTURED_ANSWER` 행이 있으면 거부한다(데이터를 지우거나 다른 유형으로 바꾸지 않는다). 없으면 CHECK와 테이블을 되돌린다.
- **운영 현황**: 운영 런타임은 아직 메모리 대화 저장소이며 PG는 환경 허용 목록으로 막혀 있다(A-6 대기). PG 활성화 전에 0002를 0001과 함께 병합하면 **운영 데이터 이행이 없다**. 활성화 후에 도입하면 운영 DB에 변경을 거는 별도 승인이 필요하다.

## 6. 프런트엔드 호환성 (`D-ask_Web-v2` 확인 결과)

읽은 파일: `src/api/types.ts`, `src/api/guards.ts`, `src/mappers/{chat,message}.ts`, `src/types/chat.ts`, `src/components/chat/{AssistantMessage,CitationList}.tsx`, 그리고 `components`·`hooks`·`pages` 전체에서 `resultType`/`result_type` 사용처.

| 사실 | 영향 |
|---|---|
| `ChatResultType`은 TS 닫힌 유니온(`'GROUNDED_ANSWER' \| 'INSUFFICIENT_EVIDENCE'`)이나, 런타임 가드는 `typeof result_type === 'string'`만 검사한다. | 새 값이 와도 **런타임에 거부되지 않는다**. 타입은 빌드 시에만 의미가 있다. |
| `toMessage`는 ASSISTANT에서 `result_type === null`만 거부하고 값을 그대로 보존한다. | `STRUCTURED_ANSWER` 메시지도 복원된다. |
| 화면 코드는 `resultType`으로 **분기하지 않는다**(해당 값이 쓰이는 곳은 주석뿐). `AssistantMessage`는 `content`와 `citations.length > 0`일 때의 `CitationList`만 렌더한다. | 구 프런트엔드는 `STRUCTURED_ANSWER`를 **답변 본문만**으로 표시한다(인용 목록 없음, 오류 없음). |
| 응답의 알 수 없는 키(`structured`)는 무시된다(요청만 `extra="forbid"`). | 호환. 단 `structured`를 쓰는 화면(배지, 마지막 확인 시각 표시)은 새 구현이 필요하다. |
| 본문은 plain text로 렌더된다(마크다운·`[1]` 파싱 없음). | 본문 템플릿은 줄바꿈과 평문만 사용한다. |

결론: **구 프런트엔드로도 깨지지 않지만 출처가 본문 한 줄로만 보인다.** 그래서 §4.3의 "본문에 출처·시각 줄 항상 포함" 규칙이 호환의 핵심이다. 새 프런트엔드는 타입에 값을 추가하고, `structured`가 있으면 출처 배지·마지막 확인 시각·미확정 표시를 렌더하며, **알 수 없는 `result_type`을 오류가 아니라 일반 답변으로 처리**해야 한다(계약에 이 규칙을 명시 — D-3).

이 확인은 프런트엔드 저장소의 기본 브랜치를 읽은 것이다. 배포된 빌드와 같다고 보장하지 않으며, `D-ask_Web-v2`는 `schemas.py`의 특정 커밋(`15c4513…`)에서 타입을 옮겼다고 밝히고 있다. 계약이 바뀌면 그 파일의 갱신이 필요하다.

백엔드 쪽 다른 소비자: `context_selection`·`admin/recover_turn`은 `result_type`에 의존하지 않는 것으로 확인했다. 구조화 답변의 본문은 대화 맥락(이전 교환)에 그대로 들어가므로, 이후 RAG 질문의 맥락화 입력에 급식 메뉴 텍스트가 섞일 수 있다 — 기능 자체는 허용되나 테스트로 영향 범위를 확인해야 한다.

## 7. 테스트와 점진적 배포

### 7.1 테스트 계획

| 영역 | 테스트 |
|---|---|
| 기존 계약 불변 | `GROUNDED_ANSWER`/`INSUFFICIENT_EVIDENCE` 응답·히스토리 JSON을 변경 전 골든과 **바이트 비교**. 새 키가 없음을 단언. |
| 도메인 | `AssistantResult` 불변식(STRUCTURED는 citations 0·structured 필수, 다른 유형은 structured 없음), 문자열 `result_type` 거부 유지. |
| 매퍼 | 외부 enum·도메인 enum 일치 테스트 확장(기존 방식), `_RESULT_TYPES`의 KeyError 설계 유지. |
| 급식 매핑 | 여섯 상태 × (응답/오류) 표(§4.4) 전부. 장애가 `NO_DATA`로 새지 않음, `STALE_REFUSED`가 turn `FAILED`로 끝나고 질문이 보존됨. |
| 학사일정 | 다섯 분류 × 응답 정책(§4.5). `CONFLICT` 기간의 시작·종료 미단정. 기준 데이터 해시 불일치 시 미사용. |
| 본문 템플릿 | 골든 문자열(출처·시각 줄, STALE 경고, 알레르기 문구). `structured`와 본문의 시각·출처 일치. |
| 멱등성 | 같은 `turn_id` 재전송이 저장된 구조화 답을 그대로 재생(재조회 없음). |
| PG | 0002 업/다운, 다운그레이드 거부, 마커 미달 시 기동 거부, 스냅샷 저장·복원 왕복, 소유자 격리·삭제 cascade, 0001 DB에서 `STRUCTURED_ANSWER` 저장 거부. |
| 프런트엔드 | MSW 핸들러에 `STRUCTURED_ANSWER`·알 수 없는 유형 추가, 인용 목록 비표시, 출처 배지 표시. |
| 회귀 | 기존 `tests_app` 전체(기존 실패 10건은 별도 추적), RAG 질의·대화 저장 기능. |

### 7.2 단계

| 단계 | 내용 | 롤백 |
|---|---|---|
| R0 | 이 설계 승인 + 소유 문서 개정(D-3) | — |
| R1 | **읽기 호환 릴리스**: 도메인·API·저장소가 `STRUCTURED_ANSWER`를 읽고 직렬화할 수 있지만 **생산하지 않는다**(플래그 off). PG 0002 병합(PG 활성화 전 권고). | 구조화 행이 아직 없으므로 `alembic downgrade 0001` 후 이전 바이너리로 복귀 가능(리비전이 정확히 일치해야 시작하므로 다운그레이드 없이는 복귀할 수 없다) |
| R2 | 프런트엔드 릴리스: 알 수 없는 `result_type` 허용 + `structured` 렌더 | 이전 빌드로 복귀 가능 |
| R3 | 플래그 on — **급식만**, 소수 사용자 | 플래그 off |
| R4 | 학사일정(승인된 §8 D-5·D-6 이후, 기준 데이터 검수 완료) | 플래그 off |

### 7.3 롤백 위험 (중요)

구조화 답변이 한 번 저장된 뒤 **R1 이전 바이너리로 되돌리면**, 그 대화를 복원할 때 `ResultType('STRUCTURED_ANSWER')`가 `ValueError`가 되어 "stored conversation violates its invariants"로 해당 대화 조회가 실패한다(§2-8). 그래서 읽기 호환(R1)을 생산(R3)보다 **먼저** 배포하고, R3 이후에는 R1 미만으로 되돌리지 않는다. 플래그 off는 안전한 롤백이고, 바이너리 롤백은 R1 이상으로만 한다.

## 8. 사용자 승인이 필요한 결정

| # | 결정 | 권고 |
|---|---|---|
| D-1 | `STRUCTURED_ANSWER` 신설(대안 C는 보완안으로 보류) | 승인 |
| D-2 | `STALE_REFUSED`·`CACHE_UNAVAILABLE`을 System Failure(`EXTERNAL_PROVIDER`, 500)로 처리. 대안: 200 `STRUCTURED_ANSWER`/`UNAVAILABLE`(사용자 안내가 친절하나 불변식 19와 충돌 소지). 새 `FailedComponent` 신설 여부 | System Failure, 새 enum 없음 |
| D-3 | 소유 문서 개정: api-specification(§4.8·§5·§10), System-Architecture(§6·§26·§30·불변식), "client는 알 수 없는 `result_type`을 견딘다" 규칙. 개정 시 ADR 작성 여부는 승인 시 결정(이번 작업은 ADR을 쓰지 않았다) | 승인 |
| D-4 | 저장 방식: 별도 스냅샷 테이블(권고) vs `messages.structured JSONB`. 0002 병합 시점: PG 활성화(A-6) 이전 | 별도 테이블, A-6 이전 |
| D-5 | 학사일정 미확정 표시 수준: ① 확정 항목만(미확정 제외·건수 안내) ② 직접 질문 시 "미확정" 라벨로 값 표시(권고) ③ 값 비공개 | ② |
| D-6 | 수작업 전사 기준 데이터를 사용자 응답의 교차 검증 근거로 써도 되는가, 필요한 검수 상태(`HUMAN_REVIEWED` 이후만), `PDF_ONLY` 값을 사용자에게 보일지, 기준 데이터 갱신 담당·절차. 이것은 M7 POLICY_HOLD(PDF RAG 서빙 보류)를 해제하는 것이 **아니다** — 별개 경로임을 명시 | 검수 완료 후에만 사용 |
| D-7 | 본문에 출처·시각 줄을 항상 포함(JSON과 중복 허용) | 승인 |
| D-8 | 프런트엔드 선행 릴리스(R2)와 기능 플래그 순서(R1→R2→R3) | 승인 |
| D-9 | 라우터가 확신 못할 때: RAG로 넘김(권고) vs 되묻기 상태 신설 | RAG fallthrough. **개정**: 급식 질문이 아님(`NOT_MEAL`)은 RAG, 급식 질문이지만 읽지 못하는 형태(`UNSUPPORTED_MEAL`)는 고정 안내문(`INSUFFICIENT_EVIDENCE`, 새 상태 신설 없음). 사용자 요청으로 변경 |
| D-10 | 날짜 해석: KST, 주 = 월~일, 연도 생략 시 학년도 안에서 해석, 학년도 밖이면 `OUT_OF_WINDOW` | 승인 |
| D-11 | 알레르기 번호는 NEIS 값 그대로 + 고정 면책 문구. `ALIAS_MATCH` 본문 이름은 NEIS 이름 | 승인 |
| D-12 | 후속 질문("내일은?") 지원은 후속 범위로 미룸 | 미룸 |
| D-13 | 기능 플래그·캐시 경로 환경변수 이름, 운영 `ReadWritePaths`·timer(배포 준비 단계) | 별도 승인 |

## 9. 이 문서가 다루지 않는 것

- 구현, 마이그레이션 파일, 스펙 개정 본문, 프런트엔드 코드.
- 시간표(`hisTimetable`): 실제 시간표와 비교하기 전에는 연결하지 않는다.
- NEIS 인증키 발급과 실수집 검증, 학교 확인이 필요한 학사일정 불일치의 해소.
- 질문 분류 규칙의 상세와 정확도 평가.

## 10. R3 운영 체크리스트 (급식 구조화 답변을 켜기 전)

R3 코드는 기본 off로 배포되며 켜는 것은 별도의 운영 결정이다. 켜기 전에 필요한 것(이 문서는 이 중 어느 것도 수행하지 않았다):

| # | 항목 | 비고 |
|---|---|---|
| 1 | NEIS 인증키 발급과 **갱신 작업 환경**의 `NEIS_API_KEY` | 요청 처리 경로는 키를 읽지 않는다. 갱신 작업(`scripts/neis_refresh.py refresh`)만 쓴다 |
| 2 | 캐시 디렉터리 생성과 권한 | 갱신 작업이 쓰고 서비스가 읽는다. 스냅샷은 `0600`으로 만들어지므로 같은 사용자이거나 권한을 맞춰야 한다. 서비스 unit이 `ProtectSystem=strict`라 읽기 경로가 보여야 한다 |
| 3 | 정기 갱신(systemd timer 등) | 급식은 월 단위로 게시된다. 기본 신선도는 48시간 초과 시 경고, 7일 초과 시 거절이므로 **적어도 하루 한 번** 갱신해야 한다 |
| 4 | `DASK_STRUCTURED_LOOKUP_ENABLED=true`, `DASK_STRUCTURED_LOOKUP_CACHE_DIR`(절대 경로), `DASK_STRUCTURED_LOOKUP_SCHOOL_NAME` | 학교 이름은 `structured.source.organization`으로 공개된다. 기본값이 없다 |
| 5 | 프런트엔드 R2 배포 | `STRUCTURED_ANSWER`를 카드로 보이려면 필요. 없어도 `answer` 본문으로 보인다 |
| 6 | PG 사용 시 0002 마이그레이션 | 운영은 아직 메모리 저장소다(ADR-016 A-6) |
| 7 | 첫 갱신 성공 확인 후 켠다 | 캐시가 없으면 급식 질문은 오류가 된다 — 켜기 전에 `scripts/neis_refresh.py meals --cache-dir …`로 조회를 확인한다 |
