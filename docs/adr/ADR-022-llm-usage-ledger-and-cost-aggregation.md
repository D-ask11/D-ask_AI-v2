# ADR-022 — LLM Usage Ledger and Cost Aggregation (M11-3)

# 1. Status

```
Decision status: Proposed (2026-10-27). 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: 구현·시험되어 `main`에 병합되었다(PR #82; 일회용 클러스터에서 시험). 리비전은 이후 M11-4(ADR-023)의 0004로 이어졌고, 원장에 응답 검증 4열이 더해졌다. 예산 예약·차단은 ADR-023이다.
Production activation: 허가되지 않았다. 기본값은 꺼짐(DASK_USAGE_LEDGER_ENABLED=false).
                       운영 DB에 리비전 0003을 적용하지 않았고 /opt/dask/current는 건드리지 않았다.
```

- 범위: **호출 단위 토큰 사용량을 PostgreSQL 원장에 append-only로 저장하고, 단가 버전으로 비용을 파생해 Asia/Seoul 달력월로 집계하는 것.** BudgetGuard가 읽을 인터페이스만 정의한다.
- 범위 밖(이번 단계에서 구현하지 않음): 예산 예약·차단·한도(M11-4), 마감 월 스냅샷, `turn_id`/`conversation_id` 연결, provider 응답 `model`·서비스 티어 기록(→ ADR-023 리비전 0004에서 구현), 환율의 일 단위 적용, 청구서 대조 자동화, 운영 활성화.
- 관계: ADR-021(토큰 수집, `UsageSink`)의 §3.3·§5가 남긴 "원장은 별도 sink의 몫"을 구현한다. ADR-016(대화 저장소의 정확 리비전·Production Guard)을 확장한다.

표기: **[검증-시험]** 이 저장소의 시험으로 확인 · **[검증-실측]** 일회용 PG14 클러스터에서 확인 · **[미검증]** · **[제안]**

---

# 2. Decision

## 2.1 구조

```
UsageRecordingLLM ─► CompositeUsageSink ─┬─ PostgresUsageLedgerSink   (정본; 실패해도 호출은 막지 않음)
                                         └─ LoggingUsageSink          (관측용 보조 사본, usage_log_enabled일 때만)
UsageLedgerReader ── monthly_spend(month) / write_health()     ← M11-4가 읽는 유일한 면
CostCalculator (dask.usage_ledger, 표준 라이브러리, Decimal)
```

- 원장은 **사실(토큰)** 만 담는다. 비용 열은 없다. 비용은 호출 시작 시점의 단가 버전에서 조회 때 파생한다. "재계산"은 저장값 수정이 아니라 재조회다.
- `UsageRecord`에 `occurred_at`(UTC, 호출 시작)을 추가했다(가산 변경, 로그 허용 목록은 그대로). `request_id`는 `dask.usage`가 표준 라이브러리만 쓰는 규칙 때문에 sink가 `dask.log.current_request_id()`로 읽는다(요청 밖이면 NULL).
- 원장은 **자기 연결 풀**(2개, `application_name=dask-usage-ledger`)을 쓴다. 대화 저장소 풀과 인스턴스 락을 건드리지 않는다. 문장 타임아웃 2 s, 락 타임아웃 1 s, 풀 대기 2 s가 요청에 더하는 최대 대기다. **[미검증]** 이 값이 지연에 주는 실제 영향은 측정하지 않았다(P-10: M10 계측으로 확인).
- 켜기: `DASK_USAGE_LEDGER_ENABLED`(기본 꺼짐). `conversation_store=postgres`가 아니면 `Settings`가 거부한다. 켜져 있으면 대화 저장소와 같은 검증(환경 표식, 정확 리비전 0003과 카탈로그, production은 최소 권한 역할)을 통과해야 하고, 실패하면 **로그만 쓰는 상태로 떨어지지 않고 기동을 중단한다.**

## 2.2 테이블 (리비전 0003)

| 테이블 | 내용 |
|---|---|
| `llm_usage_ledger` | PK `call_id`. `occurred_at`, `recorded_at`(DB가 채움), `request_id`, `purpose`, `model`, `outcome`, `usage_status`, 토큰 3열(NULL = 모름, 0 = 0개). |
| `llm_price_versions` | `model`, `effective_from`, USD per 1M tokens(입력·캐시입력·출력, `NUMERIC`), `supersedes_price_id`, `correction_reason`, `source_url`(https), `source_checked_at`. |
| `fx_rate_versions` | `krw_per_usd`, `effective_from`, 같은 정정 구조와 출처 필드. |

- CHECK: 토큰은 `REPORTED`일 때만 존재(그 외 셋 다 NULL), 0 이상, `cached <= input`. `call_id`는 32자 소문자 hex, `model`은 `_MODEL_NAME` 형식. 정정은 사유가 필수이고 사유는 정정에만 있다.
- 시퀀스가 없다(키가 `call_id`). 런타임 역할에 시퀀스 권한이 필요 없다.
- **시드가 없다.** 단가와 환율은 운영자가 공식 출처에서 등록한다(`deploy/postgres/04_register_price.sql`, `05_register_fx_rate.sql`, 오너 역할). 이 저장소의 어떤 코드·문서·시험에도 실제 모델 가격이 없다.
- 이 변경으로 기존 테이블은 바뀌지 않는다. 0002처럼 CHECK 재검증으로 대화 쓰기를 막는 일이 없다.

## 2.3 권한과 불변성

| 테이블 | 런타임 역할 필수 | 금지 |
|---|---|---|
| 기존 5개 | SELECT, INSERT, UPDATE, DELETE | TRUNCATE, REFERENCES, TRIGGER |
| `llm_usage_ledger` | **SELECT, INSERT** | UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER |
| `llm_price_versions`, `fx_rate_versions` | SELECT | INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER |
| `alembic_version` | SELECT | 쓰기 전부 |

- 2중 방어: (1) 권한(`02_grants.sql`), (2) 세 테이블의 `dask_forbid_modify()` 트리거(row UPDATE/DELETE, statement TRUNCATE)가 **오너 역할도** 막는다 **[검증-실측, 검증-시험]**. 오너가 트리거를 끌 수는 있다 — 이것은 운영자 신뢰 경계이며 런타임이 아니다. 런타임 역할은 `TRIGGER` 권한이 금지라 끌 수 없다.
- **Production Guard 확장.** `REQUIRED_TABLES`(모든 테이블)와 권한 규칙을 분리했다: `CONVERSATION_TABLES`, `APPEND_ONLY_TABLES`, `READ_ONLY_TABLES`, `TABLE_RULES`. `has_table_privilege`는 **컬럼 수준 grant를 보지 못한다** — `UPDATE(col)`만 가진 역할에서 `has_table_privilege=false`, `has_any_column_privilege=true`를 확인했다 **[검증-실측]**. 그래서 원장·단가·환율·`alembic_version`의 금지 권한은 `has_any_column_privilege`로도 검사한다. 기존 5개 대화 테이블에도 같은 검사를 적용했다(최종 검증 단계, 필수 DML 정책은 그대로).
- `schema_problems`는 여섯 트리거의 존재, `enabled`(`tgenabled='O'`), 함수 이름을 확인한다. 트리거가 사라지거나 꺼진 DB는 기동이 거부된다.
- `03_verify.sql`이 같은 행렬과 트리거를 검증하고, 시험이 가드와 verify의 일치를 확인한다.

## 2.4 중복과 불변

- `INSERT … ON CONFLICT (call_id) DO NOTHING RETURNING call_id`. `DO UPDATE`는 권한상 불가능하다 **[검증-시험]**.
- 같은 `call_id`에 같은 사실이 다시 오면 멱등(실패 아님). **다른 사실이면 첫 행을 두고** 충돌을 세고(`conflicts`), call id만 로그에 남기며 상태를 DEGRADED로 한다.

## 2.5 단가·환율 버전 정책

- **적용 시점:** 호출의 `occurred_at`(시작)에 유효한 단가. 기록·조회 시각은 쓰지 않는다. 유효 버전 = 다른 행이 대체하지 않은 행(head) 중 `effective_from <= occurred_at`의 최신.
- **실제 가격 변경(CHANGE):** 새 `effective_from` 행을 추가한다. 그 시점 이후 호출만 영향받고 이전 달 비용은 그대로다. 공식 시행일이 과거인 늦은 입력도 같은 방식이며 그 구간의 파생 비용이 달라진다(보고서에 쓴 `price_id`로 추적).
- **입력 오류 정정(CORRECTION):** `supersedes_price_id`로 잘못된 행을 가리킨다. 모델과 `effective_from`이 같아야 하고(복합 FK), 사유가 필수이며, 한 행은 한 번만 정정된다(unique, 분기 없음). 그 구간을 소급 재계산하고 잘못된 행은 감사용으로 남는다.
- 두 행이 같은 모델·같은 시작 시각의 CHANGE가 될 수 없다(부분 unique 인덱스).
- **환율:** 달력월 하나에 등록된 환율(그 달 안의 `effective_from`)만 그 달에 적용한다. 이전 달 환율을 이월하지 않는다. 없으면 KRW는 `None`이고 USD만 나온다. 기준 통화는 USD다(OpenAI가 USD로 청구).
- **공식 확인:** 모든 행에 https `source_url`과 `source_checked_at`이 필수다. 스크립트는 출처가 공식인지 검사할 수 없다 — 그 책임은 입력자다(P-7).
- **불명은 0원이 아니다.** 호출이 아래 사유로 가격을 확정할 수 없으면 `known_cost_usd`에 더하지 않고 `unknown_calls`로 센다.

| 사유 | 의미 |
|---|---|
| `NO_RESPONSE` | 응답을 관찰하지 못함 |
| `USAGE_UNAVAILABLE` | 응답은 왔으나 수치가 없음 |
| `MODEL_UNKNOWN` | 원장 행에 모델명이 없음 |
| `PRICE_MISSING` | (모델, 호출 시작)을 덮는 등록 단가 없음 |
| `CACHED_UNKNOWN` | 캐시 토큰 수를 provider가 말하지 않음 |
| `CACHED_PRICE_MISSING` | 캐시 토큰이 있는데 단가에 캐시 단가가 없음 |

## 2.6 월간 집계

- Asia/Seoul 달력월 `[1일 00:00 KST, 다음 달 1일 00:00 KST)`, `occurred_at` 기준. KST는 1988년 이후 DST가 없어 고정 UTC+9로 구현했고, 시험이 `zoneinfo`와 1990–2100년 전 월에서 일치함을 확인한다 **[검증-시험]**.
- `MonthlySpend.known_cost_usd`는 **알려진 부분**이다(`total`이라 부르지 않고 `float` 변환도 없다). `lower_bound`는 항상 True다.
- `coverage`: 원장의 첫 `recorded_at`이 월 시작 이전이면 `FULL`, 월 중이면 `PARTIAL`, 월 종료 이후이거나 행이 없으면 `NOT_COLLECTED`. **수집 시작 전 달을 0원으로 돌려주지 않는다.**
- **OpenAI 청구와 달라질 수 있다:** 청구 주기·시간대(UTC로 추정되나 **[미검증]**)와 최대 9시간의 경계 차이, 청구 시점, 세금·크레딧·할인, 같은 키·프로젝트를 쓰는 원장 밖 사용량, 기록 실패분. 이 집계는 내부 회계월이지 청구서가 아니다. 대조를 위해 D-ask 전용 프로젝트/키를 쓰는 것을 권한다 **[제안, P-11]**.

## 2.7 M11-4 연계와 기록 실패

- 예약·차단·한도는 구현하지 않았다. M11-4가 읽는 면은 `dask.usage_ledger.UsageLedgerReader`(`monthly_spend`, `write_health`)뿐이며 `ChatRuntime.usage_ledger`로 노출된다. 요청 경로는 읽지 않는다. 이 모듈에는 reserve/block/budget/limit 이름이 없다(시험이 확인).
- **기록 실패가 월간 한도의 신뢰성에 미치는 영향 (명시):**
  1. 쓰기 실패·타임아웃·프로세스 종료(provider 응답 후 INSERT 전)로 사라진 호출은 **행이 없으므로 원장이 알 수 없다.**
  2. 따라서 원장 기준 누계는 항상 **하한**이다. 한도 판단에 그대로 쓰면 실제 지출이 한도를 넘을 수 있다.
  3. M11-3의 sink는 **fail-open**이다: 요청을 막지 않고 `LedgerHealth`를 DEGRADED로 바꾸며(재시작 전까지 유지 — 사라진 기록은 복구되지 않는다), 로그에 `call_id`, 예외 클래스, SQLSTATE만 남긴다(토큰 수·URL·역할 없음, 시험이 확인).
  4. DEGRADED일 때 한도를 어떻게 다룰지(차단, 여유 마진, 청구서 대조)는 **M11-4가 결정**해야 하며 그 결정에 `write_health()`를 입력으로 써야 한다.
  5. `LedgerHealth`의 카운터는 프로세스 메모리에 있다. 재시작하면 0으로 돌아가고, 충돌 전에 실패한 쓰기는 기억되지 않는다.
  6. PG가 대화 저장소이기도 하므로 DB 장애는 대화 자체를 이미 막는다. 남는 위험은 제약 위반 같은 버그, 풀 고갈·타임아웃, 권한 회귀, 기록 직전 프로세스 종료다.
  7. 로그 sink는 보조 단서다. 로그에서 수동 백필하면 `call_id` PK가 중복을 막는다.

## 2.8 리비전·롤아웃

- `EXPECTED_SCHEMA_REVISION`을 `"0003"`으로 올렸다(정확 일치 정책 유지, 허용 집합 방식은 기각 — 정확성을 약화한다).
- 운영 적용 순서(별도 승인 P-12): **서비스 정지 → 백업 → `alembic upgrade head`(오너 역할) → `02_grants.sql` → `03_verify.sql` → 0003 릴리스 시작.** 0002 릴리스는 0003 DB를 거부하고, 0003 릴리스는 0002 DB를 거부한다. 원장·단가·환율에 행이 생긴 뒤에는 `downgrade 0002`가 거부되므로 **전진만** 가능하다(0002의 구조화 응답과 같은 정책).
- 호스트에는 `dask-pg-backup.timer`가 `pg_dump -Fc`로 DB 전체를 매일 뜬다. 원장도 자동 포함된다 **[호스트 설정 확인, 마지막 실행 결과는 미확인]**.

---

# 3. 알려진 한계와 미해결

- **[미검증]** reasoning 토큰이 `output_tokens`에 포함되어 과금되는지, 서비스 티어·배치 할인·긴 컨텍스트 요율이 모델·시점별로 다른지, OpenAI의 청구 시간대. 단가 행에는 이를 표현할 열이 없다(필요하면 새 리비전). **공식 문서로 확인하기 전에는 `PRICE_MISSING`으로 두는 것이 안전하다.**
- 단가는 **설정된 모델명** 기준이다. ADR-021이 provider 응답의 `model`을 기록하지 않기로 했으므로, 별칭이 다른 스냅샷을 가리키게 바뀌어도 원장은 알 수 없다.
- 단가 등록이 provider 가격 변경보다 늦으면 그 사이 호출은 이전 단가로 계산된다(최신 head가 무기한 유효). 이를 감지하는 만료·경고 장치는 없다.
- 오너 역할이나 개발 계정 자체의 오남용은 막지 못한다(§2.3). 운영 서비스가 개발 계정으로 돌고 DB 비밀번호가 그 계정의 그룹 읽기 파일에 있다는 사실은 ADR-016 §12와 활성화 검토(deploy/postgres-activation-readiness.md)의 Open 항목이다.
- **수집이 중간에 꺼졌다 켜진 달은 `FULL`로 보인다.** `coverage`는 원장의 첫 `recorded_at`만 보므로, 플래그를 며칠 끄고 LLM을 쓴 뒤 다시 켜면 그 사이 호출은 원장에 없는데 월은 `FULL`이다. 원장은 구멍을 감지하지 못한다 — 하한이라는 §2.7의 한계가 여기서도 적용된다. 플래그를 끄는 것은 운영 변경으로 기록해야 한다.
- **단가가 오래돼도 경고가 없다.** 최신 head가 무기한 유효하므로, provider가 가격을 올렸는데 운영자가 등록하지 않으면 비용이 **과소 계산**되고 `unknown_calls`에도 잡히지 않는다. `MonthlySpend.price_ids_used`로 어느 버전이 쓰였는지는 알 수 있으나 그 행의 `source_checked_at`이 얼마나 오래됐는지는 아직 노출하지 않는다(필요하면 후속).
- 요청 경로의 동기 쓰기가 추가하는 지연은 측정하지 않았다.
- ADR-016 A-6이 문서상 Open인데 운영이 이미 PG 저장소를 쓰는 불일치는 이 ADR이 해소하지 않는다.

# 4. 승인 항목과 이번 구현의 기본값

| # | 항목 | 이번 구현에서 적용한 값 |
|---|---|---|
| P-1 | 새 ADR로 정의, ADR-021은 각주 | ADR-022 작성, ADR-021 §3.3에 포인터 |
| P-2 | 테이블 3개 + 트리거 + 0003 | 구현 |
| P-3 | 권한 행렬 | 구현 |
| P-4 | 가드 확장 | 처음엔 새 테이블·`alembic_version`에만 적용 → **최종 검증 단계에서 기존 대화 테이블 5개에도 컬럼 수준 금지 검사 적용**(필수 DML은 테이블 수준 그대로) |
| P-5 | 정확 리비전 + 전진만 | 적용 |
| P-6 | 기준 통화 USD, KRW는 월 환율 | 적용(KRW는 선택) |
| P-7 | 출처 필수, 시드 없음 | 적용. **입력 담당자는 미정** |
| P-8 | `occurred_at` 추가, 응답 `model` 미기록 | 적용 |
| P-9 | fail-open + `LedgerHealth` | 적용 |
| P-10 | 동기 쓰기 + 짧은 타임아웃 | 2 s/1 s/2 s, **측정 전** |
| P-11 | 전용 OpenAI 프로젝트/키 | 권장만 |
| P-12 | 운영 적용은 별도 승인 | **하지 않음** |

# 5. 변경 파일

신규: `migrations/versions/0003_llm_usage_ledger.py`, `src/dask/usage_ledger.py`, `src/dask/infrastructure/persistence/postgres_usage_ledger.py`, `deploy/postgres/04_register_price.sql`, `05_register_fx_rate.sql`, 이 ADR, `tests_app/test_usage_cost.py`, `tests_app/test_postgres_usage_ledger.py`.

수정: `src/dask/usage.py`, `composition_root/config.py`, `composition_root/wiring.py`, `infrastructure/persistence/{postgres_schema,postgres_production_guard,postgres_conversations}.py`, `deploy/postgres/{00,01,02,03}_*.sql`, `tests_app/{pg_support,test_postgres_migrations,test_postgres_production_guard,test_postgres_api_integration}.py`와 문서.
