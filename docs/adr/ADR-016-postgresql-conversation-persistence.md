# ADR-016 — PostgreSQL Conversation Persistence

# 1. Status

```
Decision status: Proposed (2026-10-14). 설계 초안이다. 검토·승인 전이다. Accepted가 아니다.
Implementation status: Alembic revision 0001(스키마)과 스키마 검증 테스트(M8-3).
                       PostgresConversationRepository 어댑터와 동등성·동시성·롤백 테스트(M8-4, §9).
                       Composition Root 전환, 설정 키, Settings 변경은 없다(M8-5).
                       운영 `dask` DB에는 적용하지 않았다. 검증은 일회용 PostgreSQL 14.24 클러스터의 `dask_test`에서만 했다.
```

- 범위: **Conversation / Message / Turn / CitationSnapshot을 영속 저장할 관계형 저장소로 PostgreSQL을 채택하는 제안**, 그 논리 스키마, 마이그레이션 도구.
- 이 ADR은 `System-Architecture.md` §42의 Relational Database Open Decision을 닫는 **별도 RDB 결정 기록 후보**다(`docs/persistence-design.md` §16이 허용한 경로). 승인되기 전까지 §42는 Open이고, 이 ADR은 §42를 수정하지 않는다.
- **ADR-003(Search Store)과 분리한다.** 대화 DB를 PostgreSQL로 고르는 것은 pgvector 채택이 아니다(ADR-003 §2.2, persistence-design §14). pgvector·ANN·검색 스키마는 이 ADR의 범위가 아니다.
- 이 ADR은 `ConversationRepositoryPort`, `Conversation` 도메인 규칙, `NFR-R03` Turn 멱등성·원자성 계약, API 명세를 바꾸지 않는다.
- 번호 메모: ADR-015는 ADR-014가 동반 문서로 예약해 둔 번호(Structured Penalty Verification Policy)라 피했다.

---

# 2. Context

확인된 사실(이 세션에서 저장소와 로컬 환경을 직접 읽었다):

1. 현재 저장소는 `InMemoryConversationRepository`뿐이다. 프로세스를 재시작하면 모든 대화와 Turn 기록이 사라지고, `turn_id` 멱등성은 프로세스 수명 동안만 유효하다(`in_memory_conversations.py` 모듈 docstring, System-Architecture §33).
2. 포트는 `create / get / list_by_owner / begin_turn / complete_turn / fail_turn / delete`이고, 세 Turn 연산은 각각 `Conversation.claim_turn / complete_turn / fail_turn` 하나를 원자적으로 적용한다. `get`은 소유자로 필터링하지 않는다. 대화가 사라진 경우는 예외가 아니라 `None` / `False`다(`repository.py`).
3. `Conversation.__post_init__`이 이미 불변식을 가진다: 메시지 `sequence`는 정확히 1..n, `reply_to`는 앞선 USER 메시지, USER 메시지는 최대 한 번 답변, 모든 USER 메시지는 정확히 한 Turn에 속하고 Turn은 질문이 답변되었을 때만 COMPLETED, `GROUNDED_ANSWER`는 출처 1개 이상 / `INSUFFICIENT_EVIDENCE`는 0개.
4. `docs/persistence-design.md` §6–§7(M5-2 승인 baseline)은 관계형 어댑터가 기존 원자성과 관찰 가능한 결과를 유지해야 한다고 요구하고, PostgreSQL을 후보로만 둔다. **RDB 제품 선택은 별도 결정이라고 명시한다.**
5. 로컬 환경: `127.0.0.1:5432`와 `127.0.0.1:5433`이 수신 중이다(`ss -ltn`로 확인). Notion M8-3 가이드는 5433이 Native PostgreSQL 14.24(`dask` DB, `dask_app` 계정), 5432가 별도 Docker PostgreSQL 15라고 보고한다. 이 세션은 두 서비스에 접속하지 않았다. 버전·계정은 가이드 보고이고 이 세션이 검증한 사실이 아니다.
6. `/usr/lib/postgresql/14/bin`의 PostgreSQL 14.24 바이너리로 독립 클러스터를 띄워 검증했다(§7).

알려지지 않은 것: 운영 PostgreSQL의 확장·권한·백업 구성, 프로세스 수, 실제 부하. 이 ADR은 이를 가정하지 않는다.

---

# 3. Decision (제안)

## 3.1 PostgreSQL을 Conversation 영속 저장소로 제안한다

근거: (a) 이미 서버에 설치·재시작·접속 검증이 끝났다(가이드 M8-2). (b) 계약이 요구하는 도구가 선언적으로 있다: 행 잠금(`SELECT … FOR UPDATE`), 복합 UNIQUE·FK·CHECK, 트랜잭션 DDL. (c) 후속 persistence-design 단계(Document·Chunk 영속화)가 같은 DB를 쓸 수 있다. 단 (c)는 이 ADR이 pgvector를 채택한다는 뜻이 아니다.

## 3.2 도구: Alembic + SQLAlchemy(Core) + psycopg 3

- Alembic은 **DDL 전용**이다. `migrations/env.py`에 ORM metadata가 없고 `--autogenerate`는 지원하지 않는다. 스키마는 revision 안의 명시적 SQL이다.
- 도메인 dataclass를 ORM 모델로 바꾸지 않는다. M8-4 어댑터가 Row ↔ Domain 변환을 한다.
- 의존성은 선택 extra `postgres`(`alembic`, `sqlalchemy`, `psycopg[binary]`)에 둔다. 기본 설치와 기본 실행(InMemory)은 바뀌지 않는다. SQLAlchemy·psycopg는 `test_module_boundaries.py`가 이미 infrastructure/API 밖 import를 금지하는 기술이다.
- DB URL은 환경 변수 `DASK_DATABASE_URL`에서만 읽는다. 저장소, `alembic.ini`, 로그에 두지 않는다.

## 3.3 논리 스키마

네 테이블: `conversations`, `messages`, `turns`, `citation_snapshots`. 컬럼과 제약은 `migrations/versions/0001_conversation_persistence.py`가 소유한다. 여기에 복제하지 않고 의미만 적는다.

- `Conversation`이 aggregate root. `Message`와 `Turn`은 정규화된 행. `AssistantResult.result_type`은 ASSISTANT 메시지의 `result_type`, `sources`는 불변 `citation_snapshots` 행(`position` 순서). Document·Chunk FK는 없다 — 인용은 원천의 수명주기에 의존하지 않는 이력이다.
- Title은 저장하지 않는다(`Conversation.title`은 첫 USER 메시지에서 계산).
- `owner_id`는 **논리적 분리 값**이다. Phase 1에는 인증이 없으므로 이 컬럼과 `list_by_owner`는 보안 경계가 아니다(models.py, NFR-S02). `get`은 소유자로 필터링하지 않는다.
- 메시지 순서는 `sequence`이지 `created_at`이 아니다.

## 3.4 불변식을 누가 지키는가

| 규칙 | 데이터베이스 | 트랜잭션 / 도메인 |
|---|---|---|
| id·owner·content가 공백이 아님 | CHECK `~ '\S'` | `Message`/`Conversation` 생성자 |
| `sequence`는 1 이상이고 대화 안에서 유일 | CHECK + UNIQUE | 잠금 아래에서 `count+1` 부여 |
| `sequence`가 간격 없이 1..n | **불가능** | 부여 + 재구성 시 `Conversation(...)` 검증 |
| role별 `reply_to`/`result_type` 필수 여부 | CHECK | 생성자 |
| `reply_to`가 같은 대화의 USER 메시지 | 복합 FK(+role 고정) | 생성자 |
| `reply_to`가 **앞선** 메시지 | **불가능**(행 간 순서) | 부여 순서 + 재구성 검증 |
| USER 메시지당 답변 하나 | UNIQUE | 생성자 |
| Turn의 질문은 같은 대화의 USER 메시지, 질문당 Turn 하나 | 복합 FK(+role 고정) + UNIQUE | `claim_turn` |
| `claim_token`은 PROCESSING일 때만 존재 | CHECK | `Turn` 생성자 |
| claim 보유자만 완료·실패 | **불가능** | `UPDATE … WHERE status='PROCESSING' AND claim_token=:t` + `Conversation.complete_turn` |
| Turn이 COMPLETED ⇔ 질문에 답변 존재 | **불가능**(테이블 간) | `complete_turn`이 답변·COMPLETED를 한 트랜잭션으로 커밋 + 재구성 검증 |
| GROUNDED ⇒ 출처 ≥ 1, INSUFFICIENT ⇒ 0 | **불가능**(자식 행 개수) | 같은 트랜잭션 + `AssistantResult` 재구성 |
| 인용 스냅샷은 ASSISTANT 메시지에만, `position` 유일 | 복합 FK(+role 고정) + PK + CHECK | — |
| 삭제는 하위 전부 제거, 부활 금지 | `ON DELETE CASCADE` + FK | 같은 Conversation 행 잠금 |

"불가능"으로 적은 행은 스키마가 거짓으로 보장하지 않는다. 테스트가 그 간극을 명시적으로 기록한다(`test_source_cardinality_is_…`, `test_reply_to_pointing_at_a_later_message_is_…`).

## 3.5 트랜잭션 계약(M8-4 어댑터가 따른다)

설계 가이드(2026-10-14)를 그대로 따른다. 모든 연산은 먼저 `conversations` 행을 `FOR UPDATE`로 잠근다.

- `begin_turn`: 잠금 → 현재 상태 복원 → `Conversation.claim_turn` → 새 USER 메시지 + Turn 저장 또는 FAILED Turn 재청구(질문 행 재사용, 새 메시지 없음) → 커밋. 대화가 없으면 `None`.
- `complete_turn`: 잠금 → 현재 claim_token 검증 → ASSISTANT 메시지·`result_type`·스냅샷·COMPLETED를 **한 번에** 커밋. claim을 잃었으면 어떤 답변도 저장하지 않고 `TurnClaimLost`.
- `fail_turn`: 현재 claim_token 보유자만 FAILED로. 나머지는 no-op.
- `delete`: 같은 잠금 → 자식 CASCADE. 이후 턴 연산은 `None`.
- 드라이버 오류는 `SystemFailure(FailedComponent.DATABASE, …)`. NotFound / ClaimLost의 도메인 의미는 유지한다.

이 프로토콜의 동시성(동일 `turn_id` 8개 동시 claim → STARTED 1개, 서로 다른 turn 8개 → `sequence` 1..8, 완료와 삭제의 순서, 중도 실패 시 롤백)은 SQL 수준에서 확인했다(§7). 어댑터 자체는 아직 없다.

## 3.6 가이드 초안에서 의도적으로 바꾼 것

가이드는 "현재 코드가 다르면 코드 계약이 우선"이라 했다. 코드와 충돌한 것은 없고, 아래 셋은 초안을 **더 엄격하게** 만든 선택이다. 승인 항목이다.

1. `UNIQUE (conversation_id, message_id)` 대신 `UNIQUE (conversation_id, message_id, role)`과 `UNIQUE (message_id, role)`을 둔다. 두 열 키는 `PRIMARY KEY (message_id)`에 이미 포함된다. 역할 포함 키는 복합 FK가 대상의 role을 고정하게 해 준다.
2. 상수 생성 열 `reply_to_role`(= `'USER'`), `user_role`, `owner_role`(= `'ASSISTANT'`)을 둔다. 이로써 `reply_to`가 ASSISTANT 메시지를 가리키거나, Turn의 질문이 ASSISTANT 메시지이거나, 인용이 USER 메시지에 붙는 상태를 FK가 거부한다. 응용 코드는 이 열을 읽거나 쓰지 않는다.
3. `turns`에는 자체 순서 열이 없다. Turn 순서는 질문의 `sequence`로 복원한다(`claim_turn`이 Turn을 질문과 같은 순서로 추가하므로 동일). 왕복 테스트로 확인했다.

---

# 4. 검토한 대안

| 대안 | 평가 (이 ADR은 측정하지 않았다) |
|---|---|
| InMemory 유지 | 재시작 시 대화·멱등성이 사라진다. M8 목표(영속성)를 충족하지 못한다. |
| SQLite(단일 파일) | 단일 프로세스 modular monolith에는 충분할 수 있다. 다만 `SELECT … FOR UPDATE`가 없어 쓰기 직렬화 방식이 다르고, 이미 검증된 서버 PostgreSQL을 쓰지 않게 된다. **배제하지 않았다.** 승인자가 단일 파일 운영을 원하면 이 ADR을 대체할 후보다. |
| 다른 서버형 RDB(MySQL 등) | 이 저장소·환경에서 조사하거나 설치된 적이 없다. 비교할 근거가 없다. |
| ORM 매핑(declarative models) | 불변 dataclass 도메인을 ORM 상태 객체로 바꾼다. 도메인 type이 규칙을 소유한다는 현재 구조와 어긋난다. |

---

# 5. 이 ADR이 결정하지 않는 것

- 검색 저장소·pgvector·ANN (ADR-003).
- **Crash recovery.** persistence-design §7: PROCESSING claim의 TTL·임의 재할당은 승인된 동작이 아니다. 별도 ADR/계약 변경 전에는 어댑터도 스키마도 만들지 않았다(만료 열 없음).
- 소유자 보안 경계, 인증(Phase 1 범위 밖).
- 백업·복원(M8-7), API 통합(M8-5), 재시작 지속성 검증(M8-6).
- 운영 DB에 대한 적용 시점과 절차.

---

# 6. Consequences & Residual Risks

1. **PROCESSING이 크래시 뒤에도 남는다 (가장 큰 위험).** InMemory에서는 재시작이 PROCESSING 기록을 함께 지웠다. 영속 저장소에서는 프로세스가 claim 중 죽으면 그 Turn이 PROCESSING으로 남고, 같은 `turn_id` 재시도는 계속 `IN_PROGRESS`(TurnInProgress)를 받는다. 회복 방법이 승인되지 않았으므로 M8-4를 운영에 켜기 전에 결정해야 한다. 임시 우회로 임의 UPDATE를 하지 않는다.
2. 간극 3곳(§3.4의 "불가능" 행)은 어댑터의 트랜잭션과 재구성 검증이 막는다. 어댑터가 틀리면 DB가 잡아 주지 않는다. M8-4에서 포트 동등성·동시성 테스트로 닫아야 한다.
3. `messages.message_id`는 전역 PK다. 현재 id 생성(`uuid4().hex` + 접두사)이 충돌하지 않는다는 가정에 의존한다. 도메인은 대화 안의 유일성만 요구한다.
4. 공백 판정은 PostgreSQL 정규식 `\S`이고 도메인은 `str.strip()`이다. 일반 공백·탭·개행·유니코드 공백에서 같게 보이지만 모든 코드 포인트에서 일치함을 증명하지는 않았다. 도메인 검증이 먼저 걸러 DB는 마지막 방어선이다.
5. `downgrade`는 모든 대화 데이터를 지운다. 테스트 DB 도구이지 운영 롤백 수단이 아니다. 운영 롤백은 백업 복원(M8-7)으로 해야 한다.
6. 새 선택 의존성 3개(`uv.lock` 갱신). 기본 설치에는 영향이 없다.
7. 서버 버전 14와 다른 버전(예: Docker 15)에서는 검증하지 않았다.

---

# 7. 검증 기록 (2026-10-14)

환경: `/usr/lib/postgresql/14/bin`으로 만든 일회용 클러스터(PostgreSQL 14.24, `127.0.0.1:54390`, trust 인증, 임시 디렉터리), DB `dask_test`. 운영 `dask`(5433)와 Docker(5432)에는 접속하지 않았다.

- `alembic upgrade head` → 네 테이블 + 인덱스 + `alembic_version=0001`; 두 번째 `upgrade head`는 no-op.
- `alembic downgrade base` → 네 테이블 제거; `upgrade head` 재적용 시 컬럼·제약·인덱스 서명이 완전히 같다.
- 마지막 테이블이 충돌하는 상태의 `upgrade`는 중간에 실패하고 앞서 만든 세 테이블을 남기지 않는다(트랜잭션 DDL).
- `tests_app/test_postgres_migrations.py`: 38개 통과(스키마·제약, 도메인 6개 상태의 저장·재로드 동일성, 잠금 프로토콜 동시성, 삭제 순서, 롤백).
- 변이 확인: 제약을 하나씩 제거하면(claim_token ⇔ PROCESSING, `sequence ≥ 1`, `sequence` UNIQUE, 답변 UNIQUE) 해당 테스트가 실패한다.
- 전체 `pytest`: DB 환경 변수 없이 실행하면 본 테스트 38개는 skip된다. 전체 스위트의 실패 9건(`test_document_api.py` 멀티파트 8건, `test_hybrid_runtime.py` 1건)은 변경 전 `main`에서도 동일하게 재현된다 — 이 변경과 무관하다.

---

# 8. 승인 항목

- **A-1** PostgreSQL을 Conversation 영속 저장소로 채택한다(§3.1). 반대라면 SQLite 대안(§4)을 재검토한다.
- **A-2** Alembic + SQLAlchemy(Core, DDL 전용) + psycopg 3, 선택 extra `postgres`(§3.2).
- **A-3** §3.6의 세 가지 강화 선택.
- **A-4** Crash recovery 방침을 M8-4 운영 활성화 이전에 별도로 결정한다(§5, §6.1).
- **A-5** 승인되면 System-Architecture §42의 RDB 항목을 갱신하는 변경을 따로 낸다(이 ADR은 §42를 수정하지 않았다).
- **A-6** 운영 `dask` DB 적용은 위가 승인된 뒤 별도 승인으로 한다.

---

# 9. M8-4 구현 기록 (2026-10-14)

이 절은 **구현 사실**이다. §8의 승인 항목을 승인하지 않으며, Decision status는 Proposed로 남는다.

## 9.1 구현한 것

- `src/dask/infrastructure/persistence/postgres_conversations.py` — `PostgresConversationRepository`(포트 7개 연산 전부)와 `create_conversation_engine(url)`. 선택 extra `postgres`가 있어야 import된다. 패키지 `__init__`은 이 모듈을 import하지 않는다.
- SQLAlchemy는 **Core + `text()` SQL**만 쓴다. ORM 매핑, declarative 모델, metadata는 없다. 도메인 dataclass는 그대로이고 Row ↔ Domain 변환은 어댑터 안에 있다.
- 연산 프로토콜(§3.5 그대로): `begin_turn / complete_turn / fail_turn`은 한 트랜잭션에서 (1) `conversations` 행 `FOR UPDATE` → (2) 현재 대화 복원 → (3) `Conversation.claim_turn / complete_turn / fail_turn` 적용 → (4) 이전·이후 대화의 **차이**만 기록(메시지는 꼬리 추가, Turn은 신규 또는 상태 변경). 규칙의 사본이 어댑터에 없다 — `sequence = len(messages)+1`, 멱등성, claim 검증은 모두 도메인 코드가 실행한다. `delete`는 같은 잠금 후 CASCADE 삭제.
- 읽기(`get`, `list_by_owner`)는 잠금 없이 `REPEATABLE READ` 읽기 전용 트랜잭션 한 개로 네 테이블을 읽는다.
- 복원은 `Conversation(...)` / `AssistantResult(...)` 생성자를 거치므로 DB가 못 막는 간극 3곳(§3.4 "불가능" 행)은 읽을 때 검증된다. 위반 행은 `SystemFailure(DATABASE)`이지, 조용히 고치거나 건너뛰지 않는다.
- `_update_turn`은 읽은 상태(`status`, `claim_token`)를 조건으로 UPDATE하고 1행이 아니면 실패·롤백한다. 잠금을 우회한 작성자를 탐지하는 이중 방어선이다.

## 9.2 InMemory와 의도적으로 다른 점

| 항목 | InMemory | PostgreSQL | 판단 |
|---|---|---|---|
| `created_at` 오프셋 | 호출자의 tzinfo 유지 | 같은 시각(instant)을 UTC로 반환. `==`는 동일 | 시각은 같고 표기 오프셋만 다르다. API가 UTC로 직렬화하는지는 M8-5에서 확인 |
| NUL(`\x00`)·lone surrogate가 든 텍스트 | 저장됨 | `SystemFailure(DATABASE)`(`DataError` / `UnicodeEncodeError`). 아무것도 저장되지 않음 | 입력 검증 책임이 어디인지 결정 필요(§9.4) |
| `message_id` 유일성 범위 | 대화 안 | 전역(PK, §6.3). 충돌은 `SystemFailure` + 롤백 | 현재 id 생성기(uuid4)에서는 발생하지 않는다 |
| 읽기 비용 | O(1) | 연산당 대화 전체를 읽음(O(메시지 수)) | 도메인 규칙을 복제하지 않기 위한 선택. 대화가 매우 길어지면 재검토 |
| `list_by_owner` 순서 | 삽입 순 | `created_at, conversation_id` | 포트가 순서를 계약하지 않고 서비스가 정렬한다 |
| 에러 메시지 | — | 오류 클래스·SQLSTATE만. SQL, 값, URL 없음. 드라이버 예외는 체인하지 않는다(`from None`, NFR-S05) | `dask.api.errors`가 `exc_info`로 기록하고 `text` 로그 포맷은 원인 체인(바인딩 값 포함)을 출력하므로 |

그 밖에 관찰 가능한 결과(멱등 결과, 반환 객체의 필드, 예외 종류, `None`/`False`)는 같다 — `test_conversation_repository_contract.py`가 양쪽에 같은 계약 테스트와 무작위 연산열 차분 테스트(12 시드 × 80연산)로 확인한다.

## 9.3 Crash Recovery — 구현하지 않았고, 위험은 그대로다

어댑터는 PROCESSING의 TTL·임의 재할당·만료 열을 만들지 않았다. 프로세스나 연결이 claim 중 죽으면 DB 락은 연결과 함께 풀리지만 **Turn은 PROCESSING + claim_token으로 커밋된 채 남는다.** 같은 `turn_id` 재시도는 `IN_PROGRESS`를 받는다(`test_a_connection_killed_mid_completion_…`가 이를 사실로 기록한다). 이는 §6.1의 위험 그대로이며 A-4 결정 없이는 운영에 켤 수 없다.

## 9.4 M8-5 이전에 필요한 결정 (이 ADR이 내리지 않음)

1. Crash recovery 방침(A-4).
2. NUL / lone surrogate 입력을 어디서 거절할지(API 검증 → 400, 또는 도메인 `Message` 검증). 지금은 PostgreSQL에서 500급 `SystemFailure`다. 도메인을 바꾸는 일이므로 별도 승인이 필요하다.
3. 락 대기·문장 타임아웃 정책. 지금은 PostgreSQL 기본(무제한 대기)이고, 락을 쥔 채 멈춘 세션은 같은 대화의 쓰기를 모두 막는다.
4. 연결 풀 크기, `DASK_DATABASE_URL`을 읽는 위치(Composition Root), 시작 시 `alembic_version` 확인 여부.
5. 운영 DB 적용 절차(A-6).

## 9.5 승인 반영 계획 (미적용)

승인되기 전에는 아래를 하나도 적용하지 않았다.

| 항목 | 승인되면 바뀌는 문서·코드 | 구현 변경 여부 |
|---|---|---|
| A-1 PostgreSQL 채택 | 이 ADR의 Decision status → Accepted | 없음 |
| A-2 도구 | 변경 없음(이미 구현됨). 확정만 | 없음 |
| A-3 강화 선택 3개 | 변경 없음. 확정만 | 없음 |
| A-4 Crash recovery | 별도 ADR/계약 변경 + 포트·스키마 변경 가능성 | **있을 수 있음**(미정) |
| A-5 System-Architecture §42 | §42의 RDB 항목 갱신(별도 변경) | 없음(문서) |
| A-6 운영 적용 | 운영 절차 문서, M8-5 설정 키 | 없음 |

## 9.6 검증 기록

`/usr/lib/postgresql/14/bin`으로 만든 일회용 클러스터(PostgreSQL 14.24, `127.0.0.1:54391`, trust 인증, 임시 디렉터리), DB `dask_test`. 운영 `dask`(5433)와 Docker(5432)에는 접속하지 않았다. 결과는 작업 완료 보고에 있다. 재현은 `migrations/README.md`의 절차에 `DASK_TEST_DATABASE_URL`을 쓰고, 서비스 계층 전체를 PostgreSQL로 돌리려면 `DASK_TEST_CONVERSATION_BACKEND=postgres`를 더한다.
