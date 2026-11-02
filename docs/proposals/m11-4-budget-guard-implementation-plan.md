# M11-4 BudgetGuard — 구현 계획

```
상태 (2026-10-27): S0(문서 계약), S1(프로브 러너), S2(순수 정책 코어), S3(호출 바인딩·어댑터), S4(마이그레이션 0004), S5(PostgreSQL 가드 코어, ENFORCE만), S6(가정 증빙·불변식), S7(체크포인트·연속성·우회 감지), S8(모드·SHADOW 창·readiness), S9(설정·배선·API), S10(운영 진단), S11(활성화 리허설·운영 복구 검증)이 구현 승인되어 완료되었다. 운영 활성화·배포는 착수하지 않았다(G-1·G-2 별도 승인).
          애플리케이션 코드, 운영 DB, /opt/dask/current, 실제 OpenAI API는 건드리지 않았다. 커밋·푸시·PR 없음.
기준: ADR-023 (개정 11). 이 문서는 구현을 "각각 단독으로 통과하는 가장 작은 단위"로 나눈다.
커밋: 사용자가 직접 한다. 각 단계는 한 커밋(또는 한 PR)의 경계 후보이며, 이 계획은 커밋을 만들지 않는다.
```

## 0. 결정 상태

| 항목 | 상태 |
|---|---|
| 아키텍처 방향 | 조건부 승인 후 보완 반영 |
| P-14 / P-15 / P-17 | 승인 |
| P-16 가정 증빙을 단가 버전 행에 결합(별도 테이블 없음) | **승인** |
| P-18 SHADOW 최대 7일 | **승인.** 만료는 `ENFORCE`가 아니라 `SHADOW_EXPIRED`: ENFORCE 규칙을 적용해 준비 조건 미충족이면 유료 LLM 호출 차단, 준비 안 된 상태를 정상 ENFORCE로 표시하지 않음(ADR-023 §3.6) |
| P-19 프로브 | **러너 구현만 승인 → S1 완료.** 실제 API 호출은 금지. 모델·전용 키·비용·일정은 미결 |
| P-20 제공자 429 → `BUDGET_BLOCKED` 매핑 | **v1 제외 확정** |
| 미결 | P-2(테이블·열·리비전 전체), P-3, P-5, P-6, P-7, P-9, P-11, P-12. S2 이후 해당 단계 착수 전에 확인한다 |
| 게이트 | G-0 통과(S0~S3 범위). G-1(프로브 실행)은 **미통과**(**운영 활성화는 G-1 통과 이후에만**; S7 완료로도 바뀌지 않는다). S11 착수는 별도 승인 |
| P-21 | 응답 검증 영속화(원장 4열 + 불변식 I4). **승인됨**, S4에서 구현 |
| P-22 | **원칙 승인(개정 9)**: 운영 모델은 가능하면 날짜 스냅샷 이름으로 고정하고 그 이름의 단가 행·증빙을 등록한다 → 별칭 이동이 I4로 드러난다(ADR-023 §3.5.2 S7 구현 메모). **실제 모델의 스냅샷 지원과 가격은 G-1에서 확인하며, 그 전에는 운영 모델을 확정하거나 실제 API를 호출하지 않는다.** |
| D-3 (개정 9 재확인) | 구성 지문 변경 자체는 차단 사유가 아니다(보고만) |
| `ready` 분리 (개정 4) | 승인됨: 준비 조건에서 남은 한도 크기를 제외, `LOW_HEADROOM` 경고로 대체 |

## 1. 원칙

1. **기본값은 꺼짐.** 모든 단계 후에도 `budget_guard_mode=OFF`, 기존 동작과 객체가 동일해야 한다(꺼진 상태의 동일성 시험).
2. **한 단계 = 한 가지 책임 + 그 단계의 시험 + 문서.** 다음 단계의 코드를 미리 넣지 않는다.
3. **계약 불변**: `LLMPort`, `GenerationService`, `QueryContextualizer`, `AIPipeline`의 파일은 수정하지 않는다(`git diff --stat`으로 확인).
4. **순수 로직과 I/O 분리**: 판단은 `dask/budget.py`(표준 라이브러리만), DB는 `postgres_budget_guard.py`.
5. **실제 OpenAI 호출 없음.** 시험은 fake client/fake LLM. 프로브는 별도 승인 게이트(G-1).
6. **운영 DB 변경 없음.** PG 시험은 일회용 클러스터(`DASK_TEST_DATABASE_URL`, `pg_support`).

## 2. 의존 관계

```
S0 문서 계약
 ├─ S1 프로브 러너 ──► [G-1 프로브 실행 승인·결과] ─┐
 ├─ S2 순수 코어                                      │ (G-1은 S3의 티어 고정과 S6의 가정 집합 v1 내용을 확정)
 └─ S3 사용량·어댑터 ──► S4 마이그레이션 0004          │
              S2 + S4 ──► S5 가드 코어(ENFORCE) ◄──────┘
                             ├─ S6 가정 증빙·불변식
                             └─ S7 체크포인트·연속성·우회 감지
                                   S6 + S7 ──► S8 모드(SHADOW)·준비 확인
                                                  ├─ S9 배선·설정·API
                                                  └─ S10 진단 도구
                                       S9 + S10 ──► S11 활성화 리허설(일회용 DB, fake LLM)
```

- S1·S2·S3는 서로 독립이라 병렬 가능. S5 이후는 직렬.
- G-1(프로브)의 결과가 나쁘면 ADR을 개정하고 영향받는 단계(S3 티어, S5 산식, S6 불변식)로 되돌아간다.
- **운영 적용(마이그레이션·SHADOW·ENFORCE)은 이 계획에 없다.** S11 이후 별도 승인(P-12).

## 3. 공통 완료 기준 (모든 단계)

- 신규 시험이 통과하고 **기존 전체 시험이 통과**한다(`pytest tests_app`; PG 시험은 `DASK_TEST_DATABASE_URL` 일회용 클러스터에서). 전체 스위트에서 간헐적 GC segfault가 이전에 관찰된 적이 있다(M8-6 기록) — 실패가 아니라 충돌이면 재실행하고 별도로 기록한다.
- 해당 단계가 건드린 모듈 경계 시험(`test_module_boundaries.py`) 통과.
- 문서(ADR/주석/배포 문서)가 코드와 같은 단계에서 갱신됨.
- 비밀·프롬프트·질문·답변이 로그·진단·시험 산출물에 없다.
- 단계 보고서에 가정, 미검증, 건너뛴 것을 적는다.

## 4. 단계

### S0 — 문서 계약 ✅ 완료
- **범위(승인됨)**: ADR-023에 승인 결정 반영(P-16·P-18·P-19·P-20), **SHADOW 만료 시 Fail-Closed 정의**(`SHADOW_EXPIRED`, `ready` 표시 규칙), 프로브 계획과 이 계획의 결정 상태 일치.
- **파일**: `docs/adr/ADR-023*.md`, `docs/proposals/m11-4-budget-guard-probe-plan.md`, 이 문서.
- **완료 기준**: 문서만 변경. ADR은 미결 항목이 있어 `Proposed`로 남는다(Accepted 아님). 세 문서의 승인 상태가 같다.
- **이 단계에서 하지 않은 것(S9로 이동)**: `api-specification.md` §7.2·§7.3 수정과 ADR-021·022의 낡은 상태 문구("커밋되지 않았다") 정정. 스펙-코드 일치 시험(`test_error_boundary.py` 계열)이 있어 에러 코드 문서를 코드보다 먼저 바꾸면 깨질 수 있으므로 코드와 같은 커밋에서 한다.

### S1 — 프로브 러너 (실행 없음) ✅ 완료
- **범위(승인됨)**: `scripts/budget_probe.py`. 기본 dry-run. `--execute`는 승인 파일(계획 해시·블록·모델·단가·비용·유효기간·전용 키 증빙)과 환경(`production` 아님, 키 존재), 결과 파일 부재가 모두 맞을 때만. 요청표 24건, 상한, 중단 조건, 결과 기록, 기준 SC-1~SC-4·SC-9·SC-10 판정(SC-5~SC-8은 `PENDING_MANUAL`).
- **파일**: `scripts/budget_probe.py`, `tests_app/test_budget_probe.py`.
- **완료 기준(충족)**: dry-run이 요청 24건·바이트 합 148,864(≤ 152,000)·출력 합 10,336(≤ 11,000)·최악 비용 $0.158을 출력. 승인 조건 하나라도 어긋나면 클라이언트 생성 전에 거부. 실제 API는 호출하지 않았다.
- **시험(충족)**: fake client로 계획 형태·결정성·해시 결합, dry-run 무부작용, 승인 거부 사유 16종, 환경·블록 게이트, 실제 SDK 문이 승인 후에만 열림, 사전 전송 상한 4종, 사후 토큰·비용 상한, 4xx·429·연속 일시 오류 중단, SC 위반 시 남은 요청 미전송, 사용량 없는 응답의 최악 비용 계상, 민감정보 비노출. 주입 결함 10종을 모두 잡는지 확인.
- **비범위**: 프로브 실행(G-1).

### S2 — 순수 코어 `dask/budget.py` ✅ 완료
- **구현 결과**: `src/dask/budget.py`(순수; `dask.errors`·`dask.usage`·`dask.usage_ledger`만 import), 시험 `tests_app/test_budget_policy.py`·`test_budget_observations.py`·`test_budget_modes.py`(190개). 아래는 승인된 범위와 기준이다.
- **범위**: 타입(`Reservation`, `AdmissionDecision`, `BlockReason`, `GuardMode`, `BudgetConfig`), `BudgetBlocked(SystemFailure)`, 예약 산식, `I(call)`, `Spend`(체크포인트 포함), 관측 유효성 V-1~V-5, 입장 순서, 유효 상태 해석(설정 모드 + 에포크 시각 → `OFF`/`SHADOW`/`ENFORCE`/`SHADOW_EXPIRED`), 상태 표시 문자열(`ready`와 사유), 상수(`BUDGET_ASSUMPTION_SET`, 허용 티어). I/O 없음.
- **파일**: `src/dask/budget.py`, `tests_app/test_budget_policy.py`, `tests_app/test_budget_observations.py`.
- **완료 기준**: 표준 라이브러리만 import(경계 시험). 모든 분기에 시험. `Decimal`만 사용(float 없음).
- **시험**: 월 경계(KST, 월말 호출의 월 귀속); 예약 산식(바이트·overhead·출력 상한·단가); `I(call)` 4행 각각; `Spend`가 **중복 불가**(접두에서 외부·내부 중 하나만)와 **단조**(관측이 지출을 낮추지 못함)를 만족함을 속성 기반으로; V-1~V-5 각각의 위반이 관측을 무시하게 함; 입장 순서(동시에 여러 사유일 때 우선순위, `SHADOW_EXPIRED_NOT_READY`는 머리 사유일 뿐 순서를 바꾸지 않음); 한도 경계 `==`와 `+1`; **유효 상태 해석**: 창은 DB의 첫 SHADOW 에포크로부터 7일(6일 23시간 59분 59초는 `SHADOW`, 7일 시점부터 `SHADOW_EXPIRED`), `ENFORCE→SHADOW` 되돌림은 창을 다시 열지 않음, 만료 상태는 `ENFORCE`로 표시되지 않음, `ready=false`일 때 "ready"/"정상 ENFORCE" 문구 금지(표시 문자열 생성을 순수 함수로 두고 고정).
- **비범위**: DB, 배선.

### S3 — 사용량·어댑터 변경 ✅ 완료
- **구현 결과**: `usage.py`(호출 바인딩 `bind_call`/`CallBinding`/`current_binding`, `ResponseMeta`, `ResponseCheck`·`UnverifiedReason`, `UsageRecord`의 `service_tier`·`response_check`·`unverified_reasons`, `response_model_matches`, 보조 함수), `openai_usage.py`(`extract_response_meta`), `openai_responses.py`(`admission_required`, `max_output_tokens`·`service_tier_policy`·`admission_required` 속성, `ServiceTierPolicy`·`ServiceTierAttestation`, `service_tier="default"` 고정 정책). 시험 `tests_app/test_budget_admission.py`(122개). S2 코어도 `ready` 분리(개정 4)에 맞춰 수정(`budget.py`, 시험 5개 재작성).
- **원래 범위(승인)**: 바인딩, 응답 메타 확장, `admission_required`, `max_output_tokens`, 티어 요청·응답 검증, 하위 호환.
- **완료 기준(충족)**: 기존 `UsageRecordingLLM`·어댑터 시험(`test_token_usage.py`, `test_openai_adapter.py`)이 **수정 없이 통과**. 바인딩이 없으면 현재 동작. `admission_required` 기본 off, 기본 생성자의 요청 모양 불변. 로그 레코드의 허용 필드 불변.
- **시험(충족)**: 승인 없는 호출은 클라이언트에 닿지 않음(바인딩 없음·소진·종료 후·다른 스레드), 한 바인딩은 요청 하나, 증빙 만료·미래·누락·경계, 예약과 원장의 동일 `call_id`·`occurred_at`, `ContextVar` 복원(정상·예외·`BaseException`·중첩·복원 실패), 스레드·`asyncio`·공유 컨텍스트 동시성, 응답 티어·모델 불일치 처리, 실제 SDK 응답 모양, 기존 경로 호환, 실제 API·소켓 차단.
- **발견한 추가 설계 문제(범위 확장 없이 보고)**: 응답 모델 불일치를 영속화할 열·불변식이 ADR 스키마에 없다 → P-21. 그리고 어댑터 정책과 DB 증빙 정책의 교차 확인은 S6.
- **비범위**: 원장 저장, 가드 배선(`build_openai_llm`은 아직 기본 정책 그대로).

### S4 — 마이그레이션 0004와 스키마·권한 ✅ 완료
- **범위**: 신규 테이블 3개(`llm_budget_reservations`, `llm_budget_epochs`, `llm_budget_observations`), 트리거(테이블당 2개 → 전체 12개), `llm_price_versions`의 가정 열 6개와 모두-또는-전무 CHECK, `llm_usage_ledger.service_tier`, 원장 sink가 `service_tier` 저장·충돌 비교, 가드·권한·verify.
- **파일**: `migrations/versions/0004_llm_budget_guard.py`, `postgres_schema.py`, `postgres_production_guard.py`, `postgres_usage_ledger.py`, `deploy/postgres/{02_grants,03_verify,04_register_price}.sql`, 신규 `06_register_budget_observation.sql`, 시험(`test_postgres_migrations`, `test_postgres_production_guard`, `test_postgres_usage_ledger` 수정).
- **완료 기준**: 일회용 클러스터에서 0003→0004 업그레이드, 다운그레이드 거부(행·값이 있을 때), 카탈로그 검사 통과, 트리거 12개 존재·enabled, 권한 행렬(런타임: 예약·에포크 SELECT/INSERT, 관측 SELECT, 금지 권한 없음)이 코드·`03_verify.sql`과 일치, `EXPECTED_SCHEMA_REVISION="0004"`.
- **시험**: 마이그레이션 up/down; 가정 열이 일부만 채워지면 CHECK 위반; `dask_forbid_modify` 동작(오너 포함); 컬럼 수준 권한 금지; 0003 릴리스가 0004 DB를 거부; 원장 `service_tier` CHECK; sink가 같은 `call_id`·같은 사실을 멱등 처리하고 `service_tier`가 다르면 충돌로 셈.
- **P-21(승인됨) 반영**: 원장에 `response_model`·`service_tier`·`response_check`·`unverified_reasons` 4열을 영속화하고 불변식 I4를 ADR에 추가. 옛 행은 NULL(검증된 적 없음)로 남기고 값을 만들어 넣지 않는다. `UsageRecord`에 `response_model`을 더해 sink가 4열을 저장하고 충돌 비교에 포함한다.
- **구현 결과(S4)**: `0004_llm_budget_guard.py`, `postgres_schema.py`(카탈로그: 테이블 11·트리거 12·CHECK 74), `postgres_conversations.py`(`EXPECTED_SCHEMA_REVISION="0004"`), `postgres_usage_ledger.py`, `usage.py`(`response_model`), `budget.py`(`Invariant.I4`), 배포 SQL(`00`~`04` 갱신, 신규 `06_register_budget_observation.sql`), README 3종, 시험 `test_postgres_budget_schema.py`(139) 신규와 기존 PG 시험 갱신.
- **시험 환경**: 일회용 PostgreSQL 14(`initdb` 새 데이터 디렉터리, 포트 54390, 루프백 전용, DB `dask_test`). 기존 5432/5433/5434는 사용하지 않았고, 시험 후 클러스터를 종료하고 그 디렉터리를 삭제했다.
- **시험 결과**: PG 포함 전체 `tests_app` **5,847 통과 / 실패 0 / 건너뜀 40**(S4 착수 전 기준선 5,670 / 0 / 40). 건너뜀 40은 모두 실제 모델·키·외부 런타임이 필요한 smoke 시험과 선택 항목이다. 신규·수정 PG 시험에 결함 주입 18종 + 1종을 넣어 모두 잡는 것을 확인했다.
- **실행 주의**: PG를 포함한 전체 스위트는 약 9~14분이라 도구의 600초 제한을 넘는다. 백그라운드로 실행하고, 중단된 실행이 남기는 시험용 서버가 인스턴스 락을 쥐고 있지 않은지 확인한다(이번에 한 번 겪었다).
- **구현 중 발견**: CHECK는 식이 NULL이면 통과시킨다. 검증 열의 교차 제약이 `OR` 가지의 NULL 때문에 거부해야 할 조합(판정 없이 티어만 있는 행, 사유 배열이 NULL인 `VERIFIED`)을 허용했다 → 식 전체를 `COALESCE(…, FALSE)`로 감쌌다. 또한 단가 테이블은 예약이 FK로 참조하므로 일반 `TRUNCATE`는 FK(0A000)가 먼저 거부한다(`CASCADE`는 트리거).
- **비범위**: 가드 로직. **운영 DB 적용 없음.**

### S5 — 가드 코어 (ENFORCE만) ✅ 완료
- **범위**: `PostgresBudgetGuard`: 에포크 기록, 예약 트랜잭션(advisory lock → 집계 → INSERT, READ COMMITTED, 타임아웃), 입장 사유 `PROMPT_TOO_LARGE`/`PRICE_MISSING`/`PRICE_STALE`/`BUDGET_EXHAUSTED`/`GUARD_UNAVAILABLE`, 정산(원장 행 대체), `BudgetGuardedLLM` 래퍼.
- **파일**: `src/dask/infrastructure/persistence/postgres_budget_guard.py`, `src/dask/budget.py`(래퍼), `tests_app/test_postgres_budget_guard.py`.
- **완료 기준**: 동시 요청에서도 합계가 한도를 넘지 않음이 시험으로 입증됨. 차단 시 provider 호출 0.
- **시험(PG)**: N스레드 동시 예약에서 `Σ예약 ≤ 한도`(경계 직전에 여러 스레드가 몰리는 시나리오); READ COMMITTED가 아니면 실패하는 시험; 락 타임아웃·풀 고갈·문장 타임아웃이 모두 `GUARD_UNAVAILABLE`; 정산 시 예약이 실제 비용으로 대체되어 여유가 풀림; 원장 쓰기 실패를 주입해도 예약이 남아 계속 집계됨; 늦게 도착한 원장 행의 정산; `NO_RESPONSE` 호출이 예약액으로 남음; 월 경계(이전 달 예약이 새 달에 영향 없음); 에포크 쓰기 실패 → 가드 생성 실패.
- **비범위**: 가정 증빙, 체크포인트, SHADOW.
- **구현 결과(S5)**: `postgres_budget_guard.py`(`PostgresBudgetGuard`, `open_budget_guard`, `create_budget_engine`), `budget.py`(`CheckGroup`·`decide(checks=)`·`complete`·INCOMPLETE 상태 문구·`config_fingerprint`·`BudgetReserver`·`BudgetGuardedLLM`), 시험 `test_postgres_budget_guard.py`(91, PG)·`test_budget_wrapper.py`(55) 신규, `test_postgres_production_guard.py`에 실제 런타임 역할 시험 1개 추가. 상세와 측정은 ADR-023 §3.1 S5 구현 메모.
- **시험 환경**: 일회용 PostgreSQL 14(새 `initdb`, 루프백, 포트 54390, DB `dask_test`). 5432/5433/5434는 사용하지 않았다.
- **시험 결과**: 필수 8항목 모두 시험으로 확인 — ① 40스레드(단일 풀)·40스레드(독립 풀 4개)·크기 혼합 시험에서 정확히 한도 경계(567.09원 = 예약 10건)까지만 승인, 초과 예약 0 ② 월별 락(다른 달은 대기 없음, 같은 달은 대기 후 `GUARD_UNAVAILABLE`, 락 키가 `(BUDG, 월)`임을 `pg_locks`로 확인, 인스턴스 락과 무관) ③ INSERT·SELECT·락 문장 실패, 커밋 실패, 죽은 DB, 대기 중 백엔드 강제 종료, 풀 고갈, 문장 타임아웃 → 예약 0·provider 호출 0 ④ 같은 `call_id` 순차·16스레드 동시 → 예약 1, 한 번만 집계 ⑤ 응답 실패·`NO_RESPONSE`·`UNAVAILABLE`·가격 없는 모델 → 예약액 유지, 늦은 원장 행은 실제 비용으로 대체 ⑥ KST 월 경계(10/31 23:59:59 vs 11/1 00:00:00, 연말, 월 시작 정각) ⑦ 원장 sink가 실패해도 월 지출이 예약액 밑으로 내려가지 않음(체인 시험) ⑧ 기존 PG 시험 전체와 호환.
- **결함 주입**: S5 소스에 40종(락 제거·월 고정·REPEATABLE READ·격리 확인 제거·중복 수용·예약 망각·조인 변경·월 경계 `<=`/`>`·UTC 월·실패 재전달·차단 무시·SHADOW 상태·전체 검사·감사 열·환경/리비전 미검증·풀 오버플로·타임아웃 미적용·환율 무시·단가 신선도 무시·래퍼 변조·지문 필드 누락 등)을 한 번에 하나씩 넣어 39종을 시험이 잡았고, 1종은 동치(불필요한 대입이라 삭제함)였다.
- **구현 중 발견**: (1) 등록 환율은 그 달 **안에서** 시작해야 쓰인다(`resolve_fx`) — 시험이 9월 환율로 잘못 작성됐고 가드가 맞았다. (2) 모듈 공유 클러스터에서는 앞선 시험이 남긴 원장 행이 한 달에 섞이므로 실제 역할 시험은 기준선 대비로 단언한다. (3) 같은 `call_id` 재예약은 성공으로 돌려주지 않고 거부한다(§3.1).
- **측정**: 직렬 예약 약 7 ms. 동시 40·100건은 풀 4·2·1 어느 쪽이든 전부 응답(락이 직렬화하므로 풀 확대 효과 없음). 동시 200건은 풀 대기 2 s 초과로 28건이 차단. 월 5,000행 읽기 중앙값 22 ms. 풀 크기·타임아웃 기본값은 **잠정 유지**, 운영 값으로 확정하지 않음.

### S6 — 가정 증빙·불변식 ✅ 완료
- **범위**: head 단가 행의 가정 열 검사(`ASSUMPTION_UNVERIFIED`/`STALE`), 불변식 I1·I2·I3(`ASSUMPTION_VIOLATED`)과 새 단가 행으로 해제.
- **파일**: `postgres_budget_guard.py`, `budget.py`, 시험.
- **완료 기준**: **새 가드 인스턴스(재시작 시뮬레이션) 후에도 같은 판정**. 미검증 모델은 항상 차단.
- **시험(PG)**: 가정 열 없는 단가 → 차단; 집합 버전 불일치 → 차단; 35일 경과 → `ASSUMPTION_STALE`; I1·I2·I3 각각 위반 행 주입 → 차단, **가드 객체를 새로 만들어도 차단 유지**; `effective_from`이 위반 이후인 재확인 행 → 해제; CORRECTION 행은 해제하지 못함; 다른 모델은 영향받지 않음; 응답이 있는데 `service_tier`가 NULL이거나 `default`가 아님 → I3.
- **구현 결과(S6)**: `postgres_budget_guard.py`(증빙 읽기 `_evidence`, 불변식 SQL `_INVARIANTS`, `S6_CHECKS = {CORE, ASSUMPTIONS}`, `service_tier_policy` 인자), `budget.py`(`GuardFacts.adapter_service_tier_policy`, 미래 날짜 증빙·정책 불일치 → `ASSUMPTION_UNVERIFIED`, `AdmissionDecision.invariants`·`BudgetBlocked.invariants`, 래퍼 정책 검사), 시험 `test_budget_assumptions.py`(44, 순수)·`test_postgres_budget_assumptions.py`(78, PG) 신규, `test_postgres_budget_guard.py`(91)는 단가에 증빙을, 원장 행에 검증 열을 붙이도록 헬퍼만 바꿔 **그대로 통과**, `test_postgres_production_guard.py`에 실제 런타임 역할 시험 1개 추가·기존 1개 갱신. 상세는 ADR-023 §3.3.2 S6 구현 메모.
- **I4 확장**: 계획서 S6 범위의 "I1·I2·I3"에 승인된 I4(P-21)를 포함해 I1~I4를 모두 구현했다.
- **시험 환경**: 일회용 PostgreSQL 14(새 `initdb`, 루프백, 포트 54390). 5432/5433/5434는 사용하지 않았다.
- **결함 주입**: 24종(증빙 그룹 미적용, 위반 무시, 범위 기준 시각 오류 2종, 모델 필터 제거, I1/I2 경계, I3/I4의 NULL 처리, 응답 없는 호출 포함, 불변식 이름 뒤바뀜, 정책 미전달 2종, 다른 모델 증빙 사용, 일부 증빙 신뢰, 증빙 항상 존재, 이름 누락, 미래 날짜 수용, 35일 경계 열림, 정책 비교 제거, 래퍼 검사 제거 등)을 한 번에 하나씩 넣어 **24종 모두 시험이 잡았다**.
- **측정**: 불변식 질의를 더한 뒤에도 동시 40·100건 전부 응답(약 0.43·0.82 s), 월 5,000쌍 예약 중앙값 23 ms(S5 22 ms), 20,000쌍 106 ms.
- **구현 중 확정(ADR 개정 7)**: 미래 날짜 증빙은 `UNVERIFIED`; 어댑터 정책 교차 확인(§3.3.1-7e) 구현; 위반된 불변식 이름을 로그에.

### S7 — 체크포인트·연속성·우회 감지
- **범위**: 관측 읽기와 V-1~V-5 적용, `Spend` 합성, 에포크 연속성 `C`, `COVERAGE_GAP`/`BYPASS_SUSPECTED`(D-1)/`RECONCILIATION_STALE`(D-4)/`EXTERNAL_EXCEEDS_INTERNAL`, 구성 지문 변경 기록(D-3).
- **완료 기준**: `opening_spend`가 원장과 중복 집계되지 않음이 PG 시험으로 입증됨.
- **시험(PG)**: 월 중 활성화(접두 내부값 < 외부값 / > 외부값) 두 경우에서 `Spend`가 식과 같음; 유효하지 않은 관측(V-1~V-5 각각)은 무시되어 `COVERAGE_GAP`; 가드가 꺼진 에포크가 끼면 `C`가 이동; 월 경계 전부터 가드가 켜져 있으면 체크포인트 없이 시작; `T*` 이후 비예약 원장 행 → 차단, `T*` 이전은 허용; 10일 경고·14일 차단 경계; 외부값이 내부값을 넘으면 `max` 적용과 진단 신호; 구성 지문 변경 이력.

- **구현 결과(S7)**: `postgres_budget_guard.py`(`_EPOCHS`/`_OBSERVATIONS`/`_UNRESERVED`, `_read_continuity`, 읽기 전용 `continuity(month)`·`ContinuityReport`, `S7_CHECKS` = 세 그룹 전부, 상시 경고 로그, `spend()`가 체크포인트 반영), 시험 `test_postgres_budget_continuity.py`(81, PG) 신규, `test_postgres_budget_assumptions.py`에 스냅샷 고정 시험 4개 추가, `test_postgres_production_guard.py`에 실제 런타임 역할 시험 1개 추가. `budget.py`는 **변경 없음**(S2의 순수 규칙을 그대로 사용).
- **기존 S5·S6 시험의 변경(회귀 범위)**: 검사 그룹이 늘어 모든 예약은 이제 커버리지와 대조 나이를 본다. 고정 날짜를 쓰는 기존 시험이 이를 만족하도록 **환경만** 맞췄다: 데이터베이스 시계를 시험 시작 시각으로 고정하는 autouse 픽스처, 8월 1일부터 수집 중이던 에포크 하나(`Guards.make`가 넣음; 끄는 인자 `history=False`), 단가·증빙 시각을 고정 시계 기준으로. **단언을 바꾼 것은 의미가 바뀐 7곳뿐**: ① 검사 그룹 시험(세 그룹 전부) ② 예약 없는 원장 행이 예산 소진 시험에서 `BYPASS_SUSPECTED`도 함께 나옴 ③ 예약 없는 원장 행은 I3/I4 대상이 아니지만 우회로는 막힘 ④ 9월 호출(고정 시계로는 이미 대조 14일 초과)을 12월로 ⑤ 재확인 시험의 날짜 ⑥ 이전 달 위반 시험은 예약을 직접 삽입 ⑦ 에포크 개수 시험이 사전 수집 에포크를 제외. 나머지 단언은 그대로 통과한다.
- **결함 주입**: 27종(에포크 구간 계산·꺼진 에포크·원장 꺼짐, 관측 월 필터, 체크포인트 미반영 2곳, 우회 수·`C`·창 경계 4곳, 예약 있는 행을 우회로 셈, 그룹 미적용, 구성 변경 반전, 대조 나이, 경고 로그 2곳, 순수 규칙의 V-1/V-2/V-4/커버리지/10일/14일 경계, 외부+내부 합산, cutoff 순간, 가장 이른 cutoff)을 한 번에 하나씩 넣어 **27종 모두 시험이 잡았다**. (실행 중 도구가 중단돼 변이 하나가 소스에 남은 것을 발견해 즉시 원복하고, 변이 대상 원문이 전부 제자리임을 기계적으로 확인한 뒤 남은 5종을 다시 돌렸다.)
- **구현 중 확정(ADR 개정 8)**: 비예약 행 탐색은 `max(기준 시각, C)`부터; 구성 지문 변경은 보고만(D-3); 상시 경고는 프로세스·월당 한 번.
- **측정**: 월 5,000건 규모에서 체크포인트가 있어도 예약은 문장 타임아웃(2 s)의 절반 안에 끝난다(시험으로 고정).

### S8 — 모드(SHADOW)와 준비 확인
- **범위**: 설정 모드 `OFF`/`SHADOW`/`ENFORCE`와 유효 상태 `OFF`/`SHADOW`/`ENFORCE`/`SHADOW_EXPIRED`, SHADOW 중 "차단 대신 `would block` 기록", 예약 불가 호출의 통과와 `shadow_unreserved` 집계, **SHADOW 7일 창과 `SHADOW_EXPIRED`(ENFORCE 규칙 적용, 로그 머리 사유 `SHADOW_EXPIRED_NOT_READY`)**, 읽기 전용 `readiness()`, `ready`/사유를 싣는 상태 표시.
- **완료 기준**: **SHADOW→ENFORCE 전환 중 LLM 경로 503이 없음**, 그리고 **창이 끝났는데 준비가 안 된 상태에서는 유료 호출이 차단되고 어디에서도 정상 ENFORCE로 표시되지 않음**이 시험으로 입증됨.
- **시험(PG)**: SHADOW에서 한도 초과 상황도 호출이 통과하고 `would block`이 기록됨; 예약 불가(단가 미등록) 호출이 통과하고 `shadow_unreserved`가 증가; **7일 − 1초에는 SHADOW, 7일 시점부터 설정이 SHADOW여도 `SHADOW_EXPIRED`**(기준은 DB 시각이며 프로세스 시계를 바꿔도 변하지 않음); `SHADOW_EXPIRED` + 준비 안 됨 → 호출 차단·응답 503, LLM이 필요 없는 경로는 통과; `SHADOW_EXPIRED` + 준비됨 → 예산 강제하되 상태는 계속 `SHADOW_EXPIRED`이고 주기 경고; 같은 연속 구간에서 `ENFORCE→SHADOW` 되돌림이 창을 다시 열지 않음; 명시적 `ENFORCE` 에포크 후에는 `ENFORCE`; 설정이 `ENFORCE`인데 준비 안 됨 → `ready=false`와 사유 표시, "ready" 문구 없음; 체크포인트 등록 후 `readiness()`가 통과하고 ENFORCE로 바꿔도 첫 호출이 통과; 체크포인트 없이 ENFORCE → `COVERAGE_GAP`; `readiness()`가 DB를 쓰지 않음(읽기 전용 역할로 실행).

- **구현 결과(S8)**: `postgres_budget_guard.py`(생성자·`start`·`open_budget_guard`의 `mode`, `_state`/`resolve_state`로 도출한 유효 상태, SHADOW·OFF 경로, `Readiness`·`readiness()`·`log_startup()`, 만료 알림, `spend()`/`continuity()`의 READ ONLY), `budget.py`(`BudgetReserver.reserve`가 `None`을 돌려줄 수 있음을 명시한 타입·문서뿐, 동작 변경 없음), 시험 `test_postgres_budget_modes.py`(79, PG) 신규, `test_budget_wrapper.py`에 미예약 통과 시험 2개, `test_postgres_production_guard.py`에 실제 런타임 역할 시험 1개 추가. S5~S7 시험은 **수정 없이** 통과한다(모드 기본값이 ENFORCE).
- **결함 주입(격리된 임시 작업 트리)**: 앞선 사고(중단된 실행이 원본 소스에 변이를 남김)를 막기 위해 복사본에서만 변이를 넣고(스크립트가 모든 쓰기 경로가 복사본 안임을 단언), 끝난 뒤 원본의 코드 디렉터리(`src`, `tests_app`, `tests`, `migrations`, `deploy`, `scripts` 등) 해시 목록이 시작 전과 같음을 비교했다. 30종(상태 도출·창 계산·만료 경계·SHADOW/OFF 경로·안전 계약·알림·읽기 전용·준비 사유·기동 문구·순수 규칙 8종 등)을 넣어 **29종을 시험이 잡았고**, 1종은 동치(`readiness()`가 넘기는 `prompt_bytes`는 순수 `decide`가 준비 사유를 항상 크기 0으로 따로 계산하므로 관측 결과에 영향이 없다)였다. 첫 실행은 변이 스크립트의 원문 문자열 하나가 어긋나 중단됐으나, 격리 트리라 원본에는 아무 영향이 없었고 고쳐 다시 돌렸다. 원본의 코드 디렉터리 351개 파일 해시는 전후가 동일하다.
- **구현 중 확정(ADR 개정 9)**: SHADOW가 완화하는 것은 검사가 발견한 사유뿐 — 예약 기록 실패·DB 장애·승인 없는 전송은 모든 모드에서 차단.
- **SHADOW→ENFORCE 전환 중 503 없음(완료 기준)**: 시험으로 입증 — 공백이 있는 SHADOW 동안 호출이 하나도 거부되지 않고, 체크포인트 등록 뒤 `readiness()`가 통과하며, `ENFORCE` 재시작 뒤 첫 호출이 통과한다. 창이 끝났는데 준비가 안 된 상태는 호출이 차단되고 어디에도 `ENFORCE`/`ready`로 표시되지 않는다.

### S9 — 배선·설정·API ✅ 완료
- **범위**: `Settings`(모드, 한도, `usable_ratio`, 환율 상한, `max_prompt_bytes`, 기간 설정 등)와 프로덕션 불변식(P-1), `_pipeline_stages`에서 래퍼 적용, `build_openai_llm`의 `admission_required`, `build_stack` 노출 정리(P-3), `BUDGET_BLOCKED` 503 핸들러·`ERROR_STATUS`·OpenAPI·메시지, 스펙 문서(`api-specification.md` §7.2·§7.3), ADR-021·022의 낡은 상태 문구 정정(S0에서 이동).
- **파일**: `composition_root/{config,wiring}.py`, `api/{schemas,errors}.py`, `api/v1/router.py`, `docs/product/api-specification.md`, `deploy/dask.env.example`, 시험(`test_budget_api.py`, `test_config.py`, `test_error_boundary.py` 수정, 단일 출구 AST 시험).
- **완료 기준**: 모드 OFF에서 객체·동작이 이전과 동일. 프로덕션에서 가드/원장 없이 LLM 연결 시 기동 거부. **가드를 만들 때 어댑터의 `service_tier_policy`를 반드시 선언하고, 선언이 없거나 어댑터·단가 행이 증빙한 정책과 다르면 앱이 기동하지 않는다**(ADR-023 §3.3.1-7e; 선언 누락으로 교차 확인이 조용히 사라지면 안 된다). **운영 활성화는 G-1(프로브) 통과 이후에만** 가능하며 S9 완료가 이를 대체하지 않는다. P-22(스냅샷 이름 고정)는 원칙 승인됨 — 실제 모델의 스냅샷 지원·가격은 G-1 결과로 확정한다.
- **시험**: **정책 선언 누락 → 기동 실패, 선언과 어댑터 불일치 → 기동 실패, 단가 행의 증빙 정책과 불일치 → 호출 차단**(메시지에 비밀 없음); 503과 `BUDGET_BLOCKED`, `Retry-After` 없음, 메시지에 사유 비노출; `BudgetBlocked`가 `SystemFailure` 핸들러보다 먼저 선택됨; 차단된 턴이 FAILED이고 같은 `turn_id` 재시도가 동작; 근거 부족 응답·replay는 한도 소진 후에도 200; 맥락화 차단과 생성 차단 각각의 흐름; 단일 출구 AST(`openai` import와 어댑터 생성 위치); `ERROR_STATUS`⇔enum⇔OpenAPI⇔스펙 일치; Sentry는 사유별 1회; 프로덕션 불변식 거부 메시지에 비밀 없음.
- **구현 결과(S9)**: `config.py`(`Settings`의 `budget_*` 9개, 검증, `budget_config()`, 환경변수 로딩), `wiring.py`(`build_openai_llm`의 모드별 구성, `BudgetGuardHandle`, `build_budget_guard`, `require_budget_guard_for_serving`, `_pipeline_stages`의 래퍼 적용, 닫는 순서, `ChatRuntime.budget_guard`), `api/app.py`(운영 불변식을 가장 먼저), `api/schemas.py`·`api/errors.py`(`BUDGET_BLOCKED` 503), `observability.py`(사유 집합별 시간당 1회 보고), 문서(API 명세 §4·§7, `deploy/dask.env.example`, `deploy/README.md`, ADR-021·022 상태 문구 정정). 시험: `test_budget_settings.py`(115)·`test_budget_wiring.py`(29)·`test_budget_api.py`(16) 신규, `test_postgres_budget_wiring.py`(25, PG) 신규, `test_postgres_production_guard.py`에 실제 역할 시험 1개 추가, `test_error_boundary.py`의 표에 `BUDGET_BLOCKED` 한 줄.
- **완료 기준 확인**: 모드 OFF에서 객체·동작이 이전과 동일(래퍼 없음, 어댑터 인자 동일, DB 미접속 — 시험). 프로덕션에서 가드 없이 LLM을 연결하면 아무것도 만들기 전에 기동 거부(시험). **정책 선언 누락·불일치는 기동 실패**(Settings 수준과 래퍼 수준 모두; 단가 행의 증빙 정책과 불일치는 `ASSUMPTION_UNVERIFIED`로 호출 차단, 운영에서는 기동 거부).
- **범위 조정**: 계획서 S9의 "`build_stack` 노출 정리(P-3)"는 `stack.generation`을 감싸는 대신 **제공자가 입장 없이는 보내지 않게**(`admission_required`) 하는 방식으로 충족했다 — 노출된 참조로 호출해도 요청이 만들어지기 전에 거부된다(시험). `api-specification.md` §7.2·§7.3·§7.5와 ADR-021·022 상태 문구는 정정했다.
- **결함 주입(격리된 임시 작업 트리)**: 설정 규칙 13종(필수 값 7종, 숫자 상한·자릿수, 증빙, 기본값, 상한 토큰), 배선 12종(OFF 가드 생성, 입장·티어 정책 선언, 단계별 래퍼, 직접 호출 가능 제공자 허용, 운영 불변식, 운영 준비 검사 3종, 닫기 3종), HTTP 4종(처리기·사유 노출·`Retry-After`·상태 코드), 보고 2종, 앱의 불변식 호출 1종 — 모두 31종을 **시험이 잡았다**. 원본의 코드 디렉터리 355개 파일 해시는 전후가 동일하다.
- **하지 않은 것(요청 범위 밖)**: 운영 적용·활성화, 운영 모델명·환율 상한·페널티·월 예산 값의 확정, 실제 API 호출, G-1 실행, 진단 도구(S10), 롤아웃 문서·프리플라이트 불변식(S11).

### S10 — 진단 도구 ✅ 완료
- **범위**: `diagnostics(month)`와 `scripts/budget_report.py`(`--json`, `--readiness`, `--journal-callids`), 분류·원인·금액·이상 신호·종료 코드.
- **완료 기준**: orphan의 건수·금액(USD, KRW)·한도 대비 %·원인별 분포가 나오고, 모든 원인 분류가 데이터에서 도출됨.
- **시험(PG)**: `SETTLED`/`IN_FLIGHT`/`ORPHAN` 경계(TTL); 원인 6종 각각을 만드는 픽스처(원장 `NO_RESPONSE`+`FAILED`, `NO_RESPONSE`+`SUCCEEDED`, `UNAVAILABLE`, 단가 불명, 재시작 후 행 없음, 같은 에포크 행 없음); 금액 합계가 `Spend`의 orphan 기여분과 일치; 종료 코드 0/10/20; `--journal-callids` 대조; 읽기 전용 역할로 실행; 출력에 프롬프트·질문·답변·키 없음; `--readiness`가 ENFORCE 시 차단 사유를 모두 열거; 출력의 상태 줄이 `SHADOW_EXPIRED`·미준비 `ENFORCE`를 "ready"로 쓰지 않음(`ready=false`와 사유 목록).
- **구현 결과(S10)**: `postgres_budget_guard.py`(`diagnostics()`, `_diagnose`, `_model_section`, `_readiness_in` — `readiness()`를 같은 읽기 트랜잭션 안에서 쓰도록 분리한 동작 불변 리팩터링), 신규 `postgres_budget_diagnostics.py`(보고 구조, 고아 분류·합산, 신호·종료 코드, JSON 변환), 신규 `scripts/budget_report.py`(텍스트·`--json`·`--readiness`·`--journal-callids`·`--month`·`--epochs`, 실패 종류별 종료 코드). 시험: `test_budget_diagnostics_pure.py`(61)·`test_postgres_budget_diagnostics.py`(52, PG)·`test_budget_report_cli.py`(41, PG) 신규.
- **완료 기준 확인**: 고아의 건수·금액(USD·KRW)·한도 대비 %·원인별 분포가 나오고 모든 분류가 행에서 도출됨(원인 6종 각각의 픽스처; TTL 경계 정확히 90초; 금액 합이 `Spend`의 미정산 예약액과 일치). 종료 코드 0/10/20과 11, 실패 30~50. `--journal-callids` 대조(개수만). 읽기 전용 역할로 도구 전체 실행. 출력에 프롬프트·질문·답변·키·`call_id` 없음. 상태 줄이 `SHADOW_EXPIRED`와 미준비 `ENFORCE`를 `ready`로 쓰지 않음.
- **결함 주입(격리된 임시 작업 트리)**: 40종(고아 분류 경계·원인, 금액 합산과 반올림 방향, 월 경계, 신호·종료 코드, JSON 변환, 스냅샷 격리·읽기 전용, 한 시각, 모델별 보고, 구성 지문, 이력, CLI의 종료 코드·실패 분류·마스킹·에포크 미생성·연결 정리·상태 문구) 중 첫 실행에서 4종을 놓쳤고, 그중 3종은 **실제 시험 공백**이었다(방금 끝난 호출의 진행 중 오분류, 월 끝 순간의 소속, 잔여액의 반올림 방향) — 시험을 보강해 모두 잡았다. 나머지 1종(원장 행 없이 SETTLED)은 입력 자체를 거부하도록 `ReservationFacts`에 검증을 넣어 **동치 변이**가 되었다. 결과 39종 검출 + 1종 동치. 원본 코드 디렉터리는 의도한 3개 파일(보강한 시험 2개, 검증 1줄)만 달라졌고 오염은 없다.
- **사용자 요청으로 추가된 보고 항목**: 모델별 가정 증빙 상태·I1~I4, SHADOW 시작·만료 시각, 구성 변경 이력과 현재 지문, 체크포인트 유효성과 무시 사유, 대조 지연, 한 시점 일관성(REPEATABLE READ), 진단 전후 DB 불변.
- **하지 않은 것**: 새 차단 정책, 운영 적용, 실제 API 호출, G-1 실행, 운영 값 확정, S11.

### S11 — 활성화 리허설 (일회용 DB, fake LLM) ✅

**결과 (2026-10-29)**: 프리플라이트 `monthly budget guard` 점검(서비스와 같은 코드, 에포크 없음), 14단계 리허설(`test_budget_rehearsal.py`), 장애 9종 복구(`test_budget_recovery.py`), 롤백 가능/불가능 구간(`test_budget_rollback.py`, 이전 릴리스 실제 코드), 실제 역할 프리플라이트(`test_postgres_budget_preflight.py`), 런북(`deploy/README.md`), ADR-023 개정 12(제품 결정 D-S11-1~6). 비상 해제 경로는 추가하지 않았다. 아래 필수 검증 5항목은 모두 다루었다: 1 → 프리플라이트, 2 → 런북 R1~R9, 3 → 런북 "What is not decided"(시험값만 사용), 4 → 런북 첫 줄·프리플라이트 메시지·사람 점검표(기계 확인은 D-S11-3), 5 → "Rolling back".
- **범위**: ADR §3.6 전환 절차를 일회용 클러스터에서 처음부터 끝까지 재현하는 시험과 `deploy/README.md` 런북.
- **완료 기준**: (마이그레이션 → 단가+가정 등록 → SHADOW → 체크포인트 → readiness → ENFORCE) 흐름에서 LLM 경로가 한 번도 차단되지 않음. 롤백(ENFORCE→SHADOW 효과, 7일 후 무효)이 문서·시험과 일치.
- **시험**: 위 흐름 전체; 체크포인트를 일부러 빠뜨리면 readiness 실패; SHADOW 만료 후 체크포인트 없으면 차단(방치 방지); 월 경계를 SHADOW 중에 넘기는 시나리오; 백업 복구 리허설 스크립트 점검.
- **비범위**: 운영 적용(P-12).
- **S11 필수 검증 항목 (S9·S10 보고에서 넘겨받음 — 하나라도 빠지면 S11은 완료가 아니다)**
  1. **배포 프리플라이트가 BudgetGuard 설정과 실제 기동 불변식을 검증한다.** 지금 `scripts/deploy/preflight.py`는 `load_settings`로 설정만 읽으므로 가드가 OFF인 운영 환경 파일이 프리플라이트를 통과하고 서비스가 기동에서 거부한다. 프리플라이트가 `require_budget_guard_for_serving`과 같은 판정(운영 + 제공자 + OFF 거부, SHADOW/ENFORCE의 필수 값, 운영의 월 예산)과 가능하면 `build_budget_guard`의 운영 준비 검사(가격·증빙 선언)까지 같은 코드로 점검해야 하며, 그 시험은 "READY인데 서비스가 거부"가 불가능함을 보여야 한다. (기존 프리플라이트 시험의 환경 픽스처가 가드 없는 운영 환경을 전제하므로 픽스처 갱신이 필요하다.)
  2. **설정·가격 증빙·체크포인트 장애 시 운영 복구 절차.** 가격 행 없음·만료(35일), 증빙 만료·위반(I1~I4), 체크포인트 없음·무효(V-n)·대조 14일 만료, 우회 감지, 설정 오류로 기동 거부된 경우 각각에 대해 `budget_report.py`가 무엇을 보여 주고 운영자가 무엇을 등록·수정하면 풀리는지(예: `04_register_price.sql`, `06_register_budget_observation.sql`, 월 예산 설정)를 런북으로 쓰고, 일회용 DB에서 장애를 만든 뒤 그 절차로 풀리는 것을 시험한다. 풀 수단이 없는 장애는 목록으로 남긴다.
  3. **운영 모델 스냅샷과 비용 파라미터가 아직 미확정이다.** 환율 상한·미예약 페널티·월 예산의 운영 값, 서비스 티어 정책, P-22 날짜 스냅샷 모델명은 G-1 결과로 정한다. S11의 리허설은 **시험값**만 쓰고 어떤 문서·설정 예시에도 이 값을 확정으로 쓰지 않는다.
  4. **G-1 프로브와 G-2 승인 전 운영 배포 금지.** 이 릴리스는 가드 없는 운영 프로세스의 기동을 거부하므로, 운영 환경 파일에 가드 설정이 없는 채 배포하면 서비스가 올라오지 않는다. 런북의 첫 줄과 프리플라이트 실패 메시지에 이 금지를 명시하고, 배포 절차가 G-1 통과·G-2 승인 기록을 확인하는 단계를 갖는지 점검한다.
  5. **가드 없는 이전 릴리스로의 롤백 가능 여부와 복구 절차 검증.** 0004 스키마는 전진만 가능하고(다운그레이드는 가드 기록이 있으면 거부), 0003 릴리스는 0004 데이터베이스를 정확 리비전 검사로 거부한다. 운영에서는 `OFF`가 거부되고 `ENFORCE`로 시작한 구간의 `SHADOW`는 즉시 강제된다(§3.6). 따라서 "문제가 생기면 가드를 끈다"는 경로가 없다. S11은 (a) 롤백이 가능한 경우와 불가능한 경우를 일회용 클러스터에서 실제로 시도해 기록하고, (b) 불가능하다면 대신 쓸 수 있는 해제 수단(월 예산 상향, 단가·증빙 재등록, 체크포인트·대조 관측 등록)이 `budget_report.py`로 확인되는 복구 절차인지 시험하고, (c) 비상 해제 수단(가드를 일시적으로 비활성화하는 경로)을 둘지는 제품 결정으로 올린다.

## 5. 게이트

| 게이트 | 시점 | 필요한 것 | 통과 기준 |
|---|---|---|---|
| G-0 | S0 이전 | ADR-023 개정 2 승인(P-16 수정, P-18~P-20 포함) | 사용자 승인 — **통과**(S0·S1 범위, 2026-10-27) |
| G-1 | S1 이후 | 프로브 실행 승인(P-19), 실행, 판정 | 프로브 계획 §6 SC-1~SC-10 |
| G-2 | S11 이후 | 운영 적용 승인(P-12) | 별도 계획 |

## 6. 단계별 위험

| 단계 | 위험 | 대응 |
|---|---|---|
| S3 | 응답 티어 필드가 SDK 하한 버전에서 없을 수 있음 | `None`으로 읽히면 I3 차단(fail-closed), SDK 필드 시험 |
| S4 | 기존 테이블 DDL이 운영 가드의 컬럼 검사와 어긋남 | 가드·`03_verify.sql`·카탈로그 검사를 같은 단계에서 갱신 |
| S5 | 풀 크기 2에서 락 대기가 정상 요청을 차단 | 동시성 시험으로 풀·타임아웃 확정, 필요 시 풀 확대(P 추가). **S5 측정**: 풀 1·2·4 모두 동시 100건까지 전부 응답, 200건에서 풀 대기 초과로 일부 차단(안전한 방향) |
| S7 | 외부값 입력 오류로 한도가 비정상 | `max` 규칙(내부 아래로 못 내림), 높은 오류는 더 늦은 관측으로 대체 |
| S8 | SHADOW 중 무보호 | 7일 데이터 제한, 승인 사항 |
| S9 | 새 에러 코드를 프런트가 모름 | `code` 분기 규칙에 따라 일반 오류로 처리되는지 프런트와 확인(프런트 코드는 이 저장소에 없음) |

## 7. 이 계획이 하지 않는 것

- 구현, 커밋, 푸시, PR, 운영 DB 변경, 실제 OpenAI 호출.
- 제공자 측 지출 한도의 설정이나 의존. 그것은 이 설계의 상한이 아니다(ADR-023 §3.5.3).
- 제공자 지출 한도 오류(`429`)의 `BUDGET_BLOCKED` 매핑(P-20).
