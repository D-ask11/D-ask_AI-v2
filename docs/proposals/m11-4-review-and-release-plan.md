# M11-4 BudgetGuard — 코드 리뷰·PR 분리·G-1 준비 계획

```
상태: 계획 문서(2026-10-29). 코드 변경 없음. 커밋·푸시·PR을 만들지 않았다.
근거: S0~S11 구현·오프라인 리허설 완료 인정 + 제품 결정 D-S11-1~6 (ADR-023 개정 13). 운영 활성화는 승인되지 않았다.
범위 밖: 실제 OpenAI 호출, 운영 DB·서비스 변경, G-1/G-2 실행, 새 BudgetGuard 기능 구현.
```

## 1. 결정 사항이 어디에 있는가

| 결정 | 내용 | ADR-023 §3.11 | 런북 `deploy/README.md` |
|---|---|---|---|
| D-S11-1 | 전체 우회 스위치 없음, 제한 운영 절차 | "D-S11-1 제한 운영 절차" | "Limited operation" |
| D-S11-2 | 예약의 직접 수정·삭제 금지, 정정은 후속 설계, 수동 확인·월말 보유 수용은 **별도 결정(미결)** | "D-S11-2 정정 절차의 요구" | "Unsettled reservations" |
| D-S11-3 | G-1/G-2 기록의 기계 검증 방향 승인(설계만) | "D-S11-3 요구사항" R-D3-1~7 | "Machine check of the G-1/G-2 record" |
| D-S11-4 | 0004 기록 이후 단순 롤백 금지, 호환 수정 릴리스 우선, 백업 복구는 별도 승인 | "D-S11-4 호환 수정 릴리스" | "Rolling back" |
| D-S11-5 | 실패 에포크 기록 유지, 누적 모니터링 | "D-S11-5 모니터링 항목" | "What to watch" |
| D-S11-6 | 프리플라이트 읽기 전용 DB 연결 조건부 승인 | "D-S11-6 승인 조건과 충족 상태" | "The preflight's database connection" |

**이 결정에서 생긴 열린 항목** (구현 없이 문서에만 남긴 것):

- D-S11-1 B: 가드가 기동하지 못할 때의 제한 운영은 **이 릴리스에 없다.** 제공자를 제거한 배포물의 별도 설계가 필요하다.
- D-S11-2: 초기 운영이 수동 확인과 월말 보유를 수용할지는 **미결**이다.
- D-S11-5: 누적 경보의 임계값은 정하지 않았다(운영 기동 빈도 실측 없음).
- D-S11-6: 프리플라이트 **전체 시간 상한 없음**(C-9), **OS 서비스 사용자 검증은 절차로만**(C-10).
- 제한 운영 A(예산 0)의 시험은 임시 시험으로만 했고 시험 묶음에 없다(T-1).

## 2. 변경 파일의 기능별 분류 (69개)

레이어는 PR 후보 단위다(§4). `S`는 처음 만든 단계. 한 파일에 여러 단계의 코드가 누적된 경우 표시한다.

| 레이어 | 파일 | 단계 | 비고 |
|---|---|---|---|
| **L0 문서·계약** | `docs/adr/ADR-023-monthly-budget-guard.md`(신규), `docs/proposals/m11-4-budget-guard-implementation-plan.md`(신규), `…-probe-plan.md`(신규), 이 문서, `docs/adr/ADR-021-…`, `ADR-022-…`(포인터), `docs/product/api-specification.md`(§7.2 `BUDGET_BLOCKED`) | S0, S9, S11 | 문서만 |
| **L1 프로브 러너** | `scripts/budget_probe.py`, `tests_app/test_budget_probe.py` | S1 | 제품 코드와 독립. dry-run 기본, 승인 파일 없이 호출 불가 |
| **L2 순수 코어·호출 바인딩·어댑터** | `src/dask/budget.py`(신규), `src/dask/usage.py`, `src/dask/infrastructure/llm/openai_usage.py`, `…/openai_responses.py`; 시험 `test_budget_policy`, `test_budget_observations`, `test_budget_modes`, `test_budget_admission`, `test_budget_wrapper` | S2, S3 (+S5~S8가 `budget.py`에 누적) | I/O 없음. `LLMPort`·`GenerationService` 불변 |
| **L3 스키마 0004** | `migrations/versions/0004_llm_budget_guard.py`(신규), `migrations/README.md`, `src/dask/infrastructure/persistence/{postgres_schema,postgres_conversations,postgres_usage_ledger}.py`, `deploy/postgres/{00..05}_*.sql`, `06_register_budget_observation.sql`(신규), `deploy/postgres/README.md`, `deploy/postgres-activation-readiness.md`; 시험 `test_postgres_budget_schema`, `test_postgres_migrations`, `test_postgres_usage_ledger`, `test_postgres_backup_restore`, `test_postgres_startup_safety`, `test_postgres_api_integration` | S4 | `EXPECTED_SCHEMA_REVISION`이 0003→0004로 **바뀌는 지점** |
| **L4 PostgreSQL 가드** | `src/dask/infrastructure/persistence/postgres_budget_guard.py`(신규), `…/postgres_budget_diagnostics.py`(신규); 시험 `test_postgres_budget_{guard,assumptions,continuity,modes,diagnostics}`, `test_budget_assumptions` | S5~S8, S10(진단), S11(`start=`) | 한 파일에 5개 단계 코드 |
| **L5 설정·배선·API** | `src/dask/composition_root/{config,wiring}.py`, `src/dask/api/{app,errors,schemas}.py`, `src/dask/observability.py`; 시험 `test_budget_settings`, `test_budget_wiring`, `test_budget_api`, `test_postgres_budget_wiring`, `test_error_boundary` | S9 (+S11 `build_budget_guard(start=)`) | 기본 OFF |
| **L6 운영 진단 도구** | `scripts/budget_report.py`; 시험 `test_budget_report_cli`, `test_budget_diagnostics_pure` | S10 | 읽기 전용 |
| **L7 프리플라이트·런북·리허설** | `scripts/deploy/preflight.py`, `deploy/README.md`, `deploy/dask.env.example`; 시험 `test_deploy_preflight`, `test_serving_policy_preflight`, `test_budget_rehearsal`, `test_budget_recovery`, `test_budget_rollback`, `test_postgres_budget_preflight` | S11 | 계약 변경: 프리플라이트 DB 연결 |
| **걸치는 파일** | `tests_app/test_postgres_production_guard.py` (+761 −19) | S4, S5~S8, S9 | **L3·L4·L5로 줄 단위 분할 필요**(§4.2) |

모든 변경 파일이 레이어에 배정된다(자동 점검: 배정되지 않은 변경 파일 0).

## 3. 코드 리뷰 체크리스트

각 항목은 **무엇을 보고, 무엇이 증거인가**를 적었다. "시험"은 이미 통과한 시험이고, **[확인]** 은 리뷰어가 직접 봐야 하는 것이다.

### 3.1 기존 코드와의 호환성

- C-1 `LLMPort`, `GenerationService`, `QueryContextualizer`, `AIPipeline`의 시그니처가 **그대로**다(`git diff`로 이 파일들이 변경 목록에 없음을 확인). 증거: 변경 파일 목록, `test_budget_wiring`.
- C-2 가드 `OFF`(기본)에서 객체와 요청 경로가 가드 도입 전과 같다(래퍼 없음, 어댑터는 기존 요청 모양, DB 연결 없음). 시험: `test_budget_wiring`(OFF), `test_postgres_budget_wiring::test_off_builds_nothing_and_writes_nothing`.
- C-3 `UsageRecordingLLM`·`UsageRecord`의 변경은 **가산 호환**이다(기본값이 있고 로그 레코드에 새 필드가 나가지 않음). **[확인]** `usage.py`의 `UsageRecord` 새 필드 기본값, 로그 직렬화.
- C-4 어댑터가 `build_openai_llm` 한 곳에서만 만들어진다(AST 시험), SDK import도 한 곳.
- C-5 Phase 1 dense 기준선(P0/C0/Kanana/S0)에 영향이 없다. **[확인]** `src/dask/ai`, 검색·청킹 모듈이 변경 목록에 없다.
- C-6 `postgres_conversations.py`의 변경은 **리비전 상수 한 줄**이다. 이 한 줄이 이전 릴리스와 DB의 호환을 끊는다(의도). **[확인]** diff가 2줄인지.

### 3.2 보안

- C-7 어떤 출력·로그·오류에도 DSN, 비밀번호, API 키, 프롬프트, 답변, 호출 ID가 없다. 시험: `test_budget_report_cli`(`assert_clean`), `test_budget_api`, 프리플라이트 시험, `test_budget_recovery::R7`.
- C-8 모든 SQL이 바인드 매개변수를 쓰고 문자열 조합이 없다. **[확인]** `postgres_budget_guard.py`의 `text(...)`에 f-string 조합이 없는지(리허설 시험의 `travel()`은 시험 코드이며 고정 시각 리터럴만 넣는다).
- C-9 **프리플라이트 전체 시간 상한**: 문장 2 s, 락 1 s, 풀 2 s, 연결 `database_connect_timeout_seconds`는 있으나 **총 상한이 없다.** 허용 여부 판단 **[확인]**(D-S11-6 조건 "타임아웃" 부분 충족).
- C-10 **서비스 사용자 검증**: DB 역할은 코드가 확인하고 OS 사용자는 확인하지 않는다. 코드로 강제할지 **[결정]**(D-S11-6 부분 충족).
- C-11 권한: 런타임 역할은 가드 두 테이블에 `SELECT, INSERT`, 나머지에 `SELECT`만. `UPDATE/DELETE/TRUNCATE`는 트리거가 소유자에게도 거부. 시험: `test_postgres_production_guard`(실제 역할), `test_postgres_budget_schema`. **[확인]** `02_grants.sql` diff.
- C-12 예약·원장·에포크·관측이 append-only이고 정정 경로가 없다(D-S11-2). 시험: `test_budget_recovery::R9`.
- C-13 프리플라이트/가드가 비밀을 **읽지 않는다**(`OPENAI_API_KEY`는 `SET`만 표시). 보고 도구는 키를 읽지 않는다.

### 3.3 마이그레이션 0004

- C-14 전진만 가능, 다운그레이드는 기록이 있으면 거부(`cannot downgrade 0004`), 기록이 없으면 정확한 역연산. 시험: `test_postgres_budget_schema`, `test_budget_rollback`.
- C-15 기존 행은 새 열이 `NULL`("검증된 적 없음")이고 값을 만들어 넣지 않는다, 백필 없음. 시험: `test_postgres_budget_schema::test_old_and_new_rows_…`.
- C-16 실패한 업그레이드는 아무것도 남기지 않는다(트랜잭션). 시험 있음.
- C-17 카탈로그 검사(`postgres_schema.py`)가 0004 구조를 알고, 트리거를 끄면 시작 시 발견된다. 시험: 있음. **[확인]** CHECK 식은 비교하지 않는 한계(문서화됨).
- C-18 `03_verify.sql`·`00~05` 스크립트가 0004 기준이며 `06`은 소유자 전용·모든 값 필수·기본값 없음. 시험: `test_postgres_production_guard`의 등록 스크립트 시험.
- C-19 운영 DB 적용 순서와 **백업이 필수 단계**로 문서에 있다(D-S11-4).

### 3.4 설정

- C-20 신규 변수 중 **기본값이 없어야 하는 것**: 환율 상한, 미예약 페널티, 티어 정책(+증빙). **[확인]** `Settings`에 기본값이 없고 `.env.example`에 숫자가 없다.
- C-21 운영에서 월 예산은 명시 필수, 비운영 기본 5000. 값은 `1e12` 미만·소수 10자리 이하(거대 지수 거부). 시험: `test_budget_settings`.
- C-22 `OFF`는 운영+제공자에서 거부(`require_budget_guard_for_serving`)되고, 우회 변수·플래그가 **없다**(D-S11-1). **[확인]** 환경 변수 목록에 "비활성화"류가 없는지.
- C-23 프리플라이트와 서비스가 같은 함수를 부른다(`load_settings`, `require_budget_guard_for_serving`, `build_budget_guard(start=False)`). 시험: 일치 시험(환경 변형 표), 실제 역할 시험.
- C-24 `start=False`가 에포크를 쓰지 않고 연결을 남기지 않는다. 시험: `test_postgres_budget_preflight`. 변이 시험: 포착됨.
- C-25 시험값이 운영 값처럼 보이지 않는다. **[확인]** `BUDGET_TEST_ENV`, `deploy/dask.env.example`, 런북에 확정 숫자가 없다.

### 3.5 오류 매핑

- C-26 `BUDGET_BLOCKED`는 **503**이고, 문구는 고정이며 `Retry-After`가 없다. 상한·잔액·사유가 응답에 없다(사유는 로그). 시험: `test_budget_api`.
- C-27 제공자의 429는 `INTERNAL_ERROR`(500)로 남고 `BUDGET_BLOCKED`로 매핑되지 않는다(P-20). 시험 있음.
- C-28 예약을 **기록하지 못한** 모든 경우(DB 불가, INSERT 실패, `call_id` 중복, 락 타임아웃)가 모든 모드에서 차단이다. 시험: `test_postgres_budget_modes`, `test_postgres_budget_wiring`.
- C-29 모델이 필요 없는 응답(`INSUFFICIENT_EVIDENCE`, 재생, `/health`, 문서·대화 조회)은 200으로 남는다. 시험: 있음.
- C-30 Sentry 보고가 사유 집합당 1시간 1회이며 값이 없다. **[확인]** `observability.py` 스크러버.

### 3.6 정합·동시성·시간

- C-31 월은 Asia/Seoul 달력월, 모든 경계가 닫힌/열린 구간으로 시험되었다. 상태는 프로세스 시계가 아니라 **DB 시계와 에포크**로 도출된다.
- C-32 동시 예약 합계가 한도를 넘지 않는다(40 스레드, 4개 독립 풀). 월별 advisory lock, READ COMMITTED 고정과 격리 수준 검사.
- C-33 SHADOW는 7일 창, 만료 시 `SHADOW_EXPIRED`는 ENFORCE 규칙이고 ENFORCE로 표시되지 않는다.
- C-34 `ready=true`가 준비 안 된 가드에 표시되지 않는다(문구까지 시험).

### 3.7 시험·문서 품질

- T-1 **제한 운영 A(예산 0)의 시험**: 임시 시험으로만 확인(`503`, 제공자 0회, 예약 0건, 비LLM 200). 시험 묶음에 추가하는 것을 제안한다(구현이 아니라 시험).
- T-2 리허설 시험의 시간 이동(`travel`)이 시험 밖으로 새지 않는다(`monkeypatch` 사용). 같은 클러스터를 공유하는 시험은 고유 모델 이름을 쓴다.
- T-3 `test_deploy_preflight.py`의 자동 사용(autouse) 스텁 픽스처는 `runtime_paths`를 쓰는 다른 시험 파일도 import해야 한다(`test_serving_policy_preflight.py`에서 한 번 실패했다).
- T-4 문서가 시험값을 확정으로 쓰지 않는다, 런북 첫 줄이 G-1/G-2 배포 금지다.

## 4. 커밋·PR 분리 계획

### 4.1 제안: 스택 PR 8개 (아래에서 위로)

각 PR은 앞 PR 위에 쌓고, **그 PR의 시험이 통과하는 상태**로 만든다. 제안 제목은 저장소 관례(`feat(...)`, `docs(...)`, `test(...)`)를 따른다.

| PR | 내용 | 제안 커밋 제목 | 검증(§4.3) |
|---|---|---|---|
| P0 | L0 문서·계약 | `docs(m11-4): add ADR-023, plan and probe plan` | 문서만 |
| P1 | L1 프로브 러너 | `feat(m11-4): add the budget probe runner (dry-run by default)` | 62 passed |
| P2 | L2 순수 코어·바인딩·어댑터 | `feat(m11-4): add the budget policy core and admitted-call binding` | 536 passed |
| P3 | L3 스키마 0004 | `feat(m11-4): add migration 0004 for the budget guard` | 432 passed (PG) |
| P4 | L4 PostgreSQL 가드 | `feat(m11-4): add the PostgreSQL budget guard` | 432 passed (PG) |
| P5 | L5 설정·배선·API | `feat(m11-4): wire the budget guard (default OFF) and BUDGET_BLOCKED` | 200 passed |
| P6 | L6 운영 진단 | `feat(m11-4): add the read-only budget report` | 106 passed (PG) |
| P7 | L7 프리플라이트·런북·리허설 | `feat(m11-4): check the guard in the preflight; runbook and rehearsals` | 149 passed (PG) |

권장 병합 순서는 위 순서 그대로다. P5까지 병합해도 운영 동작은 **기본 OFF**라 달라지지 않지만, **P5 이후 릴리스는 운영 프로세스가 가드 없이 기동을 거부한다**(P-1). 따라서 P5~P7이 들어간 릴리스를 운영에 올리는 일은 G-1·G-2 이후여야 한다(런북 첫 줄).

**더 거친 대안 (4개):** (A) 문서+러너(P0+P1), (B) 코어+스키마+가드(P2~P4), (C) 배선+진단(P5+P6), (D) 프리플라이트·런북(P7). 줄 단위 분할 지점이 적지만 리뷰 단위가 크다(B는 시험을 포함해 1.5만 줄 안팎).

### 4.2 분할이 어려운 지점 (줄 단위 분할 필요)

1. **`tests_app/test_postgres_production_guard.py`** — 한 파일에 세 레이어가 섞여 있다. 이전 릴리스 버전을 새 스크립트에 돌리면 25건이 실패한다(시험으로 확인). 따라서 **통째로 어느 한 PR에 넣을 수 없다**:
   - P3: 기존 기대값 변경 hunk(리비전 0003→0004, 스크립트 목록, 등록 스크립트 시험, 0004 테이블 권한·트리거 시험: 현재 번호 약 1~1055행 + 1588행 이후).
   - P4: 실제 역할에서의 가드 시험(`…reserves_in_production…`, `…assumption_checks…`, `…continuity_reads…`, `…modes_and_readiness…`: 약 1054~1461행).
   - P5: `…start_in_production_refuses_an_unprepared_model…`(`build_budget_guard`를 import: 약 1462~1529행).
   `git add -p`로 나누고, 나눈 뒤 **각 PR에서 이 파일의 시험이 통과하는지** 일회용 DB로 다시 확인해야 한다(이 계획은 그 분할을 아직 하지 않았다).
2. **`postgres_budget_guard.py`(1,427줄)** 는 S5~S11이 누적된 한 파일이다. 단계별로 줄 단위로 되돌릴 수 있지만 비용이 크고 오류 위험이 있다. **레이어 단위(P4 한 PR)** 로 올리고 PR 설명에 단계별 구획(예약 트랜잭션, 증빙, 연속성, 모드·준비, 진단)을 적는 것을 권한다.
3. **`budget.py`(1,303줄)** 도 같다(S2~S8 누적). P2 한 PR.
4. **`start=` 매개변수**(`open_budget_guard`, `build_budget_guard`)는 S11이 만들었지만 P4·P5의 파일 안에 있다. 기본값 `True`라 이전 동작과 같으므로 P4·P5에 포함하고, 그 시험은 P7에서 처음 나온다. PR 설명에 적는다.
5. **문서 파일**(`deploy/README.md`)은 S9(예산 설정·보고 도구)와 S11(런북)이 섞여 있다. P5에는 S9 부분을, P7에는 S11 부분을 줄 단위로 나눠 올리거나, 문서는 P7에 모으고 P5 PR 설명에서 참조한다. 후자가 단순하다.

6. **R2(F-C) 이후의 배치.** 코드: `Observation.entered_at`·V-6·V-7은 `budget.py`(P2), 읽는 경로는 `postgres_budget_guard.py`(P4), 등록 스크립트 검사는 `06_register_budget_observation.sql`(P3). 시험: `test_budget_observations.py`(P2)와 `World.observe`(`test_postgres_budget_continuity.py`, P4)의 `entered_at`, `test_postgres_production_guard.py`의 두 곳 — 시간 상수를 실제 시계 기준으로 만든 `OBSERVATION`(P3 hunk)과 S7 실제 역할 시험의 `entered_at`(P4 hunk) — 은 같은 파일의 서로 다른 레이어 hunk다. 새 `test_postgres_budget_observation_time.py`는 `budget_report.py` 시험 도우미(P6)와 `cluster` 픽스처를 가져오므로 **P6에 둔다**(P4에 두면 P6 도우미가 없어 깨진다). 이 배치는 R2 직후의 작업 트리 기준이며 실제 분할 리허설을 다시 해야 한다.

7. **R3(F-D) 이후의 배치.** `usage.py`·`usage_ledger.py`·`openai_responses.py`와 `test_budget_not_sent.py`(순수 시험)는 P2. 마이그레이션 0004의 상태 CHECK 변경·`postgres_schema.py`·`test_postgres_budget_schema.py`의 NOT_SENT 시험은 P3. `postgres_budget_guard.py`의 SQL 두 곳과 `postgres_budget_diagnostics.py`는 P4, `wiring.py`의 `check_service_tier_attestation`은 P5(그 시험은 `test_budget_wiring.py`와 `test_deploy_preflight.py`의 새 시험, P5/P7), `budget_report.py` 줄 하나는 P6. `test_postgres_budget_not_sent.py`는 `budget_report.py` 시험 도우미(P6)와 `create_openai_app`(P5)을 쓰므로 **P6**. `test_postgres_budget_guard.py`의 `add_ledger`는 P4. 같은 파일에 여러 레이어가 섞이는 곳이 늘었으므로 분할 리허설을 다시 해야 한다.

### 4.3 이 계획이 확인한 것과 확인하지 못한 것

일회용 PostgreSQL에서 **이전 릴리스의 `HEAD`** 위에 레이어를 누적해 올리며, 각 레이어에 속한 시험만 돌렸다. `test_postgres_production_guard.py`는 위 이유로 뺐다.

| 레이어 | 결과 |
|---|---|
| P1 | 62 passed |
| P2 | 536 passed |
| P3 | 432 passed |
| P4 | 432 passed |
| P5 | 200 passed |
| P6 | 106 passed (처음에는 `test_budget_diagnostics_pure.py`를 P4에 넣어 실패: 그 시험이 `budget_report.py`를 읽는다 → **P6에 속한다**) |
| P7 | 149 passed (전체 `test_postgres_production_guard.py` 포함 상태에서) |

**확인하지 못한 것:** (1) 각 PR 시점의 **전체** `tests_app` 통과(레이어 시험만 돌렸다), (2) `test_postgres_production_guard.py`의 줄 단위 분할 후 통과, (3) 중간 PR이 서로 독립적으로 병합 가능한지(스택이라 순서대로만 가능), (4) 실제 커밋 그래프. 커밋 전에 같은 방식의 리허설을 **실제 분할 파일로** 한 번 해야 한다.

## 5. G-1 프로브에 필요한 사전 결정과 미완료 게이트

### 5.1 게이트 상태

| 게이트 | 상태 | 내용 |
|---|---|---|
| G-0 | **통과** | ADR-023 개정 2 승인(S0·S1 범위) |
| G-1 | **미통과** | 프로브 실행·판정(프로브 계획 §6 SC-1~SC-10) |
| G-2 | **미승인** | 운영 적용·활성화 승인(P-12). S11 결과 검토에서도 승인하지 않았다 |

### 5.2 G-1 시작 전에 사람이 결정해야 하는 것 (프로브 계획 §9, P-19 미결)

1. **프로브 대상 모델 확정.** 기록상 `gpt-5.4-mini`는 가정이다. 날짜 스냅샷을 쓸지(P-22: 운영 모델은 가능하면 날짜 스냅샷 고정), 별칭을 쓸지. **스냅샷 지원과 가격은 G-1에서 확인한다.** 다른 모델이면 프로브를 그 모델로 다시 한다.
2. **프로브 전용 프로젝트·키.** 서비스 키·개발 계정 키는 안 된다. 전용 키 준비 확인과 보관 방법.
3. **비용·요청 수 승인.** 요청 24건, 예상 최대 약 $0.16, 중단 상한 $0.20. 단가가 다르면 러너가 다시 계산한다.
4. **실행 일정과 담당자.** Day 1·Day 2(UTC·KST 날짜가 모두 다른 두 날), 사용량을 **24시간 뒤** 대시보드에서 읽는 사람.
5. **단가 원문 확인 담당.** 실행 시 `--price-input/--price-output`에 넣을 값을 공식 페이지 원문에서 확인.
6. **블록별 승인 파일 작성.** 승인자가 직접 쓰며, 러너는 만들지 않는다(`plan_sha256`, 블록, 모델, 단가, 유효기간 7일 이내).
7. **결과 저장 위치와 판정 보고서 담당**(`evaluation/diagnostics/m11-4-budget-probe/`).

### 5.3 G-1이 정하거나 확인하는 값 (G-2·활성화의 입력)

G-1의 결과가 있어야 정해지고, 지금은 **어느 문서에도 확정으로 쓰지 않았다**:

- 운영 모델과 날짜 스냅샷, 서버가 `service_tier="default"`를 수락하는지(수락 거부면 `PROJECT_ATTESTED_DEFAULT`로 전환).
- 서비스 티어 정책과 그 증빙(35일마다 재확인).
- 환율 상한, 미예약 호출 페널티, 월 예산 값(5,000원은 ADR의 예산이지만 운영 설정 값의 승인은 G-2).
- 운영 가격 행과 가정 증빙 행의 등록(`04_register_price.sql`).
- `observation_settle_hours`(SC-8이 24시간을 넘기면 재논의).

### 5.4 G-1 이후·G-2 이전에 남는 것

- **G-2 승인** (운영 적용 계획: 백업 → `alembic upgrade head` → 권한·검증 스크립트 → 가격 등록 → SHADOW → 체크포인트 → ENFORCE). 별도 계획 문서가 필요하다.
- 운영 DB의 **0004 미적용** 상태 확인(이 작업은 접속하지 않았고, 운영 릴리스에 0004 코드가 없다는 사실에서 추정했다).
- 운영 환경 파일의 가드 설정(값은 G-1/G-2 결과). 운영 env 파일은 이번에도 바꾸지 않았다.
- **D-S11-3 구현**(G-1/G-2 기록의 기계 검증): 요구사항 R-D3-1~7의 설계가 먼저다.
- **D-S11-2 결정**: 정정 절차 설계 + 초기 운영이 수동 확인·월말 보유를 수용할지.
- **D-S11-1 B 설계**(제공자를 제거한 제한 운영 배포물)를 활성화 전에 할지 후에 할지.
- 코드 리뷰와 PR 분리(이 문서 §3, §4), 병합.
- 제한 운영 A 시험의 묶음 추가(T-1), 프리플라이트 전체 시간 상한(C-9)과 OS 사용자 검증(C-10)에 대한 판단.
- 운영 호스트 안정성: 저장소 메모 기준으로 M11-1 진단에서 배포가 BLOCKED였다(커널 GPF, 비정상 종료). 이 작업에서 다시 확인하지 않았고 그 상태를 바꾸지도 않았다.

## 6. 이번 작업이 하지 않은 것

실제 OpenAI API 호출, 운영 DB(5432/5433/5434)·`/opt/dask/current`·운영 uvicorn 변경, G-1/G-2 실행, 새 기능 구현, 커밋·푸시·PR 생성. 기존 미커밋 변경은 보존했다.

## 7. 코드 리뷰 지적의 처리 상태 (2026-10-29)

| 지적 | 상태 | 비고 |
|---|---|---|
| F-G 프리플라이트 프로브가 소켓 신뢰 점검보다 먼저·무관하게 실행 | **R1에서 수정** | 예산 점검을 소켓 점검 뒤로 옮기고, 소켓 점검이 실패하면 연결하지 않음("database check not run"으로 실패). 시험: `test_deploy_preflight.py` 끝부분 |
| F-E 월간 대조 의무와 알림 부재 | **R1에서 문서화** | 런북 "Monthly reconciliation". 알림은 **구현하지 않았고 미해결 위험 OR-1**(ADR-023 R-13) |
| F-F 롤백 문서의 기준 릴리스 | **R1에서 정정** | 운영 릴리스 `e124beb`(리비전 `0002`, DB 실제 리비전은 **추정**), 롤백 창은 첫 단가 등록에서 닫힘. 낡은 `0003` 설명 정정 |
| F-D 실패·미전송 호출이 최악 비용으로 남음 | **R3에서 수정(미전송 한정)** | `NOT_SENT`(어댑터가 보고한 미전송만 0원 정산), 기동·프리플라이트 증빙 검사. **제공자 장애 중 실패 호출의 최악 비용 유지는 그대로**(서킷 브레이커 미구현, OR-2/R-14) |
| F-C 관측의 `observed_at` 신뢰 | **R2에서 수정** | V-6(DB now)·V-7(`entered_at`)을 읽는 경로에 적용, 등록 스크립트가 미래 시각·오프셋 없는 시각을 거부. 스키마 변경 없음; 테이블 CHECK는 결정 사항으로 남김 |
| F-B 에포크 무한 누적·전수 읽기 | **R4에서 수정** | 예약·readiness·spend가 현재 구간의 첫 에포크 1행만 읽음(인덱스 2개, 시작 수에 무관: 10만 개 233→1 ms). 에포크 누적 자체는 그대로(append-only) |
| 낮은 지적(`bind_call` 공개, `occurred_at` 신뢰, 상태 고정 표시 등) | 미해결 | |
