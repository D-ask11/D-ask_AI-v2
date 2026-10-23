# ADR-016 — PostgreSQL Conversation Persistence

# 1. Status

```
Decision status: Accepted (2026-10-14), 범위 한정 — A-1 · A-2 · A-3 · A-5, 그리고 M8-6에서 A-4.
                 A-4(Crash recovery)는 ADR-017(Accepted, 2026-10-14)로 결정됐다. 결정이지 운영 승인이 아니다.
                 A-6(운영 DB 적용)은 Open이다. §8 참조. [2026-10-23, M11-5-10] 코드는 production을 받아들일 수
                 있게 준비됐지만(§12) 승인은 주어지지 않았고, 운영 DB에는 아무것도 적용하지 않았다.
Implementation status: Alembic revision 0001(스키마)과 스키마 검증 테스트(M8-3).
                       [현재 상태, 2026-10-22 문서 정정(M8-9)] 스키마 헤드는 revision 0002, 테이블은 5개다
                       (`structured_result_snapshots` 추가, §11). 위와 아래의 "0001"·"네 테이블" 서술은 각 단계 당시의 기록이다.
                       PostgresConversationRepository 어댑터와 동등성·동시성·롤백 테스트(M8-4, §9).
                       Composition Root 선택, 설정 키, 시작 시 검증, 수명주기, API 통합 테스트(M8-5, §10).
                       Crash recovery(단일 인스턴스 락 + 시작 시 복구 + 락 손실 fail-closed + 운영자 CLI)와
                       그 검증(M8-6, ADR-017 §10).
                       운영 `dask` DB에는 적용하지 않았다. [M8-5~M11-5-9까지 운영 활성화는 코드로 차단되어 있었다(§10.3).
                       M11-5-10부터 코드는 production을 §12의 조건 아래 허용한다. 스위치는 `DASK_CONVERSATION_STORE=postgres`뿐이며 그 값이 A-6의 몫이다.]
                       검증은 일회용 PostgreSQL 14.24 클러스터의 `*_test` DB에서만 했다.
```

- 범위: **Conversation / Message / Turn / CitationSnapshot을 영속 저장할 관계형 저장소로 PostgreSQL을 채택하는 제안**, 그 논리 스키마, 마이그레이션 도구.
- 이 ADR은 `System-Architecture.md` §42의 Relational Database Open Decision을 닫는 **별도 RDB 결정 기록**이다(`docs/persistence-design.md` §16이 허용한 경로). 범위는 **Conversation 영속 저장소**다. §42의 갱신은 이 ADR이 아니라 A-5의 별도 변경으로 했다(§10.1).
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

네 테이블: `conversations`, `messages`, `turns`, `citation_snapshots`. 컬럼과 제약은 `migrations/versions/0001_conversation_persistence.py`가 소유한다. 여기에 복제하지 않고 의미만 적는다. *(M8-3 시점의 기록. 현재는 다섯 번째 테이블 `structured_result_snapshots`가 있고 리비전 `0002_structured_result_snapshots.py`가 소유한다 — §11.)*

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

1. **[M8-6에서 ADR-017로 해결됨 — 구현·검증 기록은 ADR-017 §10. 아래는 결정 전 서술이다.]** **PROCESSING이 크래시 뒤에도 남는다 (가장 큰 위험).** InMemory에서는 재시작이 PROCESSING 기록을 함께 지웠다. 영속 저장소에서는 프로세스가 claim 중 죽으면 그 Turn이 PROCESSING으로 남고, 같은 `turn_id` 재시도는 계속 `IN_PROGRESS`(TurnInProgress)를 받는다. 회복 방법이 승인되지 않았으므로 M8-4를 운영에 켜기 전에 결정해야 한다. 임시 우회로 임의 UPDATE를 하지 않는다.
2. 간극 3곳(§3.4의 "불가능" 행)은 어댑터의 트랜잭션과 재구성 검증이 막는다. 어댑터가 틀리면 DB가 잡아 주지 않는다. M8-4에서 포트 동등성·동시성 테스트로 닫아야 한다.
3. `messages.message_id`는 전역 PK다. 현재 id 생성(`uuid4().hex` + 접두사)이 충돌하지 않는다는 가정에 의존한다. 도메인은 대화 안의 유일성만 요구한다.
4. 공백 판정은 PostgreSQL 정규식 `\S`이고 도메인은 `str.strip()`이다. 일반 공백·탭·개행·유니코드 공백에서 같게 보이지만 모든 코드 포인트에서 일치함을 증명하지는 않았다. 도메인 검증이 먼저 걸러 DB는 마지막 방어선이다.
5. `downgrade`는 모든 대화 데이터를 지운다. 테스트 DB 도구이지 운영 롤백 수단이 아니다. 운영 롤백은 백업 복원(M8-7)으로 해야 한다. *(0002 이후 `downgrade 0001`의 제약과 릴리스 롤백 위험은 §11.5.)*
6. 새 선택 의존성 3개(`uv.lock` 갱신). 기본 설치에는 영향이 없다.
7. 서버 버전 14와 다른 버전(예: Docker 15)에서는 검증하지 않았다.

---

# 7. 검증 기록 (2026-10-14)

> M8-3 시점의 기록이다: 리비전 0001, 네 테이블. 현재 헤드는 0002, 테이블은 5개이며 그 검증은 §11.4다. 아래 수치는 당시의 것이라 고치지 않았다.

환경: `/usr/lib/postgresql/14/bin`으로 만든 일회용 클러스터(PostgreSQL 14.24, `127.0.0.1:54390`, trust 인증, 임시 디렉터리), DB `dask_test`. 운영 `dask`(5433)와 Docker(5432)에는 접속하지 않았다.

- `alembic upgrade head` → 네 테이블 + 인덱스 + `alembic_version=0001`; 두 번째 `upgrade head`는 no-op.
- `alembic downgrade base` → 네 테이블 제거; `upgrade head` 재적용 시 컬럼·제약·인덱스 서명이 완전히 같다.
- 마지막 테이블이 충돌하는 상태의 `upgrade`는 중간에 실패하고 앞서 만든 세 테이블을 남기지 않는다(트랜잭션 DDL).
- `tests_app/test_postgres_migrations.py`: 38개 통과(스키마·제약, 도메인 6개 상태의 저장·재로드 동일성, 잠금 프로토콜 동시성, 삭제 순서, 롤백).
- 변이 확인: 제약을 하나씩 제거하면(claim_token ⇔ PROCESSING, `sequence ≥ 1`, `sequence` UNIQUE, 답변 UNIQUE) 해당 테스트가 실패한다.
- 전체 `pytest`: DB 환경 변수 없이 실행하면 본 테스트 38개는 skip된다. 전체 스위트의 실패 9건(`test_document_api.py` 멀티파트 8건, `test_hybrid_runtime.py` 1건)은 변경 전 `main`에서도 동일하게 재현된다 — 이 변경과 무관하다.

---

# 8. 승인 항목

| 항목 | 내용 | 상태 (2026-10-14) |
|---|---|---|
| **A-1** | PostgreSQL을 Conversation 영속 저장소로 채택한다(§3.1). 반대라면 SQLite 대안(§4)을 재검토한다. | **Accepted** |
| **A-2** | Alembic + SQLAlchemy(Core, DDL 전용) + psycopg 3, 선택 extra `postgres`(§3.2). | **Accepted** |
| **A-3** | §3.6의 세 가지 강화 선택. | **Accepted** |
| **A-4** | Crash recovery 방침을 운영 활성화 이전에 별도로 결정한다(§5, §6.1). | **결정됨 — ADR-017 Accepted(2026-10-14): R2′ + R1.** 구현·검증은 M8-6에서 일회용 클러스터에서 했고 그 기록은 ADR-017 §10.8이다(별도 기록). 운영 환경에서의 검증은 없다 — A-6의 몫이다. 운영 활성화 금지는 A-6 전까지 유지(§10.3) |
| **A-5** | System-Architecture §42의 RDB 항목을 갱신하는 변경을 따로 낸다. | **반영됨(별도 변경, 미커밋)** — §10.1 |
| **A-6** | 운영 `dask` DB 적용은 위가 승인된 뒤 별도 승인으로 한다. | **Open** — A-4가 결정됐어도 승인되지 않았다(필요한 추가 항목: ADR-017 §10.10). M11-5-10은 코드·시험·역할 스크립트를 *준비*했을 뿐 승인하지 않았다(§12). 승인 전에는 운영 `dask.env`에 `DASK_CONVERSATION_STORE=postgres`를 넣지 않는다 |

## 8.1 Accepted로 전환한 근거와 범위 (2026-10-14, M8-5)

전환은 M8-5 작업 지시("충돌이 없다면 ADR-016을 Accepted로 전환")에 따른 것이다. 아래 근거를 직접 확인했다. 이 전환은 **작업 트리의 문서 변경**이며 커밋되지 않았다 — 승인자의 검토 대상이다.

**승인 근거 (확인된 사실)**
- 스키마와 마이그레이션은 일회용 클러스터에서 적용·복원·재적용으로 검증됐다(§7, 38 tests).
- 어댑터는 포트 7개 연산을 구현하고, InMemory와 같은 계약 테스트와 무작위 차분 테스트(12 시드 × 80 연산)를 통과한다(§9).
- M8-5에서 같은 HTTP 여정이 두 저장소에서 같은 정규화 transcript를 낸다(§10.5).
- 선택 의존성 extra이므로 기본 설치와 기본 실행(InMemory)은 바뀌지 않는다.

**충돌 검토 (소유 문서를 읽고 대조했다)**
| 문서 | 내용 | 판정 |
|---|---|---|
| System-Architecture §42, §6(Port), §33 | RDB는 Open Decision. 영속 저장소는 `(conversation_id, turn_id)` 유일성과 claim·완료 각각 하나의 transaction을 제공해야 하고 구체 설계는 RDB 결정에 속한다. | 충돌 없음. 어댑터가 요구를 충족한다. §42·§6 문구는 A-5로 갱신(§10.1). |
| System-Architecture §33 "claim 이후의 실패는 FAILED로 해제한다. 따라서 영구 PROCESSING turn은 남지 않는다" **(M8-6에서 §33을 고쳤다)** | 해제 호출(`fail_turn`)이 **성공하는** 경우에 대한 서술이다. | **영속 저장소에서는 프로세스 사망 시, 그리고 프로세스가 산 채로 저장소 장애를 겪어 해제가 실패할 때도 거짓이 된다(ADR-017 §2·§3).** 이 ADR이 만든 충돌이 아니라 영속 저장소가 드러낸 것이다. A-4/ADR-017로 분리했고 §33은 수정하지 않았다. |
| persistence-design §6–§7 | 관계형 어댑터는 기존 원자성과 관찰 결과를 유지해야 한다. 만료·재청구를 만들지 말 것. | 충돌 없음. 어댑터는 만료 열도 재청구도 없다. |
| persistence-design §16 | RDB 선택은 §42 또는 별도 RDB 결정 기록이 소유한다. | 이 ADR이 그 별도 기록이다. |
| ADR-003 §2.2 / D3 / T3 | RDB 제품 선택은 별도. "pgvector를 택하면 결합". | 충돌 없음 — 이 ADR은 pgvector를 채택하지 않는다(범위 밖). **ADR-003 §9의 "Relational Database 선택 미착수"는 낡았다.** ADR-003의 소유자가 갱신할 일이며 이 변경에서 손대지 않았다. T3(Postgres 이외로 확정)은 발동하지 않았다. |
| api-specification §9 "process 재시작을 넘는 turn idempotency — Relational Database 결정(§10 A11)" | 재시작을 넘는 멱등성은 RDB 결정 뒤로 미룬 항목. | 이 결정으로 **가능해졌지만 제공되지는 않는다.** 운영 활성화 전까지 명세 문장은 참이다. 활성화 때 A11과 §4.3.1 갱신이 필요하다. |
| m2-service-baseline §2.8, T11 | in-process 저장소는 잠정. "Relational Database ADR로 conversation store가 확정되면 §2.8 대체". | T11 발동 조건이 충족됐다. §2.8은 기록 문서이므로 운영 활성화 때 대체한다. 지금은 InMemory가 기본이라 사실과 어긋나지 않는다. |
| System-Architecture §42.2 C5 | RDB ADR로 conversation 저장 방식이 바뀌면 exchange 조회 방식 재검토. | 재검토 트리거. PostgreSQL 어댑터의 `get`은 대화 전체를 읽는다(§9.2). 운영 활성화 때 측정과 함께 판단한다. |

**이 전환이 하지 않는 것**: Crash recovery의 구체 동작을 확정하지 않는다(A-4). 운영 DB 적용을 승인하지 않는다(A-6). 성능 최적값을 주장하지 않는다(§10.2). pgvector·검색 저장소를 정하지 않는다.

---

# 9. M8-4 구현 기록 (2026-10-14)

이 절은 **구현 사실**이다(작성 당시 Decision status는 Proposed였다. 승인 상태는 §8이 소유한다).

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

## 9.3 Crash Recovery — 구현하지 않았고, 위험은 그대로다 *(M8-4 시점의 기록. M8-6에서 ADR-017로 해결·구현됐다)*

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

---

# 10. M8-5 구현 기록 — 서비스 연결과 API 통합 (2026-10-14)

> **M8-6 이후의 독자에게.** 이 절은 M8-5 시점의 기록이라 "Crash recovery 미해결"이라고 적는다. 그 부분은 M8-6(2026-10-14)에서 ADR-017이 Accepted로 결정하고 구현했다 — 현행 상태는 ADR-017 §10이다. 운영 활성화 차단(§10.3)은 A-6 때문에 그대로다. 이 절의 `test_postgres_crash_recovery_gap`은 `test_postgres_crash_recovery`로 바뀌었다.

이 절은 **구현 사실과 근거**다. §9.4의 다섯 항목 중 1(A-4)과 5(A-6)는 닫지 않았다.

## 10.1 문서 변경

- 이 ADR: Decision status → Accepted(범위 한정), §8 승인 표와 §8.1 근거·충돌 검토.
- `System-Architecture.md` §42(A-5): 열린 항목 목록에서 `Relational Database`를 빼고, 닫힌 범위와 **닫히지 않은 범위**를 적은 주석을 달았다. §6의 Port 설명 한 문장도 "Open Decision으로 남아 있으므로"가 사실이 아니게 되어 고쳤다. §33과 §42.2는 손대지 않았다(§8.1의 충돌 행 참조).
- 새 문서: `ADR-017-conversation-turn-crash-recovery.md`(Proposed). 구현하지 않았다.
- `api-specification.md` §4.3: NUL·lone surrogate를 400으로 거절한다는 한 문장(§10.4).

## 10.2 설정 키와 기본값

모든 키는 환경 변수 `DASK_*`이며 `Settings`(`composition_root/config.py`)가 소유한다. **아래 기본값은 측정 없이 정한 잠정값이다. 최적값이라고 주장하지 않는다.**

| 키 | 기본 | 근거 (저장소의 사실) |
|---|---|---|
| `DASK_CONVERSATION_STORE` | `memory` | 기존 동작 유지. `memory` \| `postgres`만 허용 |
| `DASK_DATABASE_URL` | 없음 | `postgresql+psycopg://…` 형식만 허용. Alembic과 같은 변수(§3.2). `postgres`를 고를 때만 읽으며, URL이 있다는 사실만으로는 아무것도 선택되지 않는다. `repr`에서 제외 |
| `DASK_DATABASE_POOL_SIZE` | 10 | 단일 worker(`--workers 1`)의 요청 스레드풀 상한 40 이하. 연결은 짧은 transaction 동안만 쥐고 **AI 호출 중에는 쥐지 않는다**. PostgreSQL 기본 `max_connections`(100)의 일부로 두어, 같은 서버를 쓰는 다른 DB에 여유를 남긴다 |
| `DASK_DATABASE_MAX_OVERFLOW` | 0 | 상한을 정확하게 만든다(순간 급증 없음) |
| `DASK_DATABASE_POOL_TIMEOUT_SECONDS` | 5 | 풀이 고갈되면 무한 대기 대신 5초 뒤 실패 |
| `DASK_DATABASE_CONNECT_TIMEOUT_SECONDS` | 5 | 도달 불가·무응답 DB가 요청을 매달지 않게 한다(libpq) |
| `DASK_DATABASE_LOCK_TIMEOUT_MS` | 5000 | 같은 대화의 행 잠금 대기. 잠금을 쥔 쪽은 짧은 transaction이어야 하므로, 이보다 길면 멈춘 세션으로 본다 |
| `DASK_DATABASE_STATEMENT_TIMEOUT_MS` | 10000 | 문장은 PK 인덱스 조회·삽입이다. 이보다 길면 비정상 |

- 모두 양수여야 한다. PostgreSQL이 `0`을 "무한 대기"로 읽는 `lock_timeout`·`statement_timeout`과 libpq의 `connect_timeout=0`을 설정으로 만들 수 없다(NFR-R02).
- 한 연산의 최악 대기는 `pool_timeout + lock_timeout + statement_timeout`의 합 이하로 유한하다(기본 약 20초). 클라이언트·프록시 제한과 맞는지는 측정하지 않았다.
- 재측정 계획: 부하 측정 없이 이 값을 조정하지 않는다. 필요해지면 풀 대기 시간과 `55P03`/`57014` 발생 수를 먼저 관측한다.

## 10.3 선택, 시작 시 검증, 차단

**선택**: `Settings.conversation_store == "postgres"`일 때만 `wiring.build_conversation_store`가 `PostgresConversationRepository`를 만든다. 선택 extra가 없으면 `postgres` extra 설치를 안내하는 시작 오류다.

**시작 시 검증**: (1) `verify_database_environment` — DB가 자신을 이 프로세스의 환경용으로 표시했는지(§10.10), (2) `verify_schema_revision` — `alembic_version`이 정확히 `EXPECTED_SCHEMA_REVISION`(`0001`) 한 행인지, **그리고** 카탈로그의 실제 구조가 그 리비전과 일치하는지(§10.10). 이것이 연결 확인도 겸한다. 없으면 "마이그레이션되지 않음", 다르면(더 오래됐든 더 새롭든) 거절한다. **마이그레이션을 적용하지 않는다** — 운영자의 명시 단계다. `EXPECTED_SCHEMA_REVISION`은 상수이므로 서비스는 Alembic도 `migrations/` 디렉터리도 필요 없고, 테스트가 Alembic head와의 일치를 고정한다.

**조용한 대체 금지**: URL 누락, 잘못된 형식, 연결 실패, 미마이그레이션, 리비전 불일치 모두 시작 실패다. 어떤 경우에도 InMemory로 바뀌지 않는다(변이 검사로 확인: 대체를 넣으면 5개 테스트가 실패한다).

**수명주기**: 엔진은 시작 단계에서 만들고, 이후 단계가 실패하면 즉시 dispose한다. 정상 종료는 FastAPI lifespan이 dispose한다. 호출자가 `conversations`를 직접 넘기면 그 엔진은 호출자의 것이다. 테스트가 서버 쪽 `pg_stat_activity`로 시작 실패 뒤와 종료 뒤의 연결 수가 0임을 확인한다.

**운영 활성화 차단**(2026-10-14 보완으로 3중, §10.10) **[2026-10-23 개정, M11-5-10 — §12]**: `Settings`는 `environment`가 허용 목록(`POSTGRES_ENVIRONMENTS = ("local", "test", "production")`)에 없으면 `postgres`를 거절한다. 원래는 `("local", "test")`였고 `production`은 거절 대상이었다. 이름이 `production`인지가 아니라 **허용 목록**이므로 `staging`이나 오타는 지금도 막힌다. `load_settings`는 `DASK_ENVIRONMENT`가 **명시되지 않으면** postgres를 거절하고, 시작 시 DB 표식이 환경과 맞아야 한다. 우회용 설정 키는 없다. `production`은 추가 조건(로컬 직접 URL, `production` 표식, 리비전 `0002`, 런타임 역할 검증, §12) 없이는 시작하지 못한다. `scripts/deploy/preflight.py`가 `load_settings`를 쓰므로 URL 규칙의 거절은 `ExecStartPre`에 도달한다(연결은 열지 않는다).

## 10.4 입력 규칙 — NUL과 lone surrogate (§9.4 항목 2 해결)

- 위치: 도메인(`Message`)이 아니라 **경계**. `ConversationService._require_*`(owner·conversation_id·turn_id), `ChatUseCase.ask`(query), `ChatRequest` 검증기. 도메인 모델은 바꾸지 않았다.
- 결과: `400 INVALID_REQUEST`(`api-specification.md` §7.4), 저장소와 무관하게 동일. 메시지는 고정 문구이고 값을 되돌려 주지 않는다. 아무것도 저장하지 않는다.
- 제거·치환하지 않는다. 사용자가 보내지 않은 텍스트를 저장하는 것은 거절과 다른 결함이다.
- 변경 사실: InMemory에서도 이 입력이 이제 400이다(이전에는 저장됨). 경로 변수 `conversation_id`의 NUL은 이전에 404였고 이제 400이다.
- `X-Owner-Id`의 **형식** 검증은 계속 미룬다(`api-specification.md` §9). 여기서는 저장 가능성만 본다. HTTP 서버가 헤더의 NUL을 따로 거절하고(uvicorn + h11에서 원시 요청으로 확인: 400) surrogate는 latin-1에 없어 와이어에서 올 수 없으므로, 이 규칙이 닿는 실제 경로는 본문(JSON 이스케이프 `\ud800`)과 경로(`%00`)다.
- **닫히지 않은 것**: 서버가 만드는 값 — LLM 답변, citation 발췌 — 에 NUL이 들어 있으면 PostgreSQL은 `SystemFailure`(500)로 실패하고 그 turn은 FAILED가 된다(InMemory는 저장). 입력이 아니므로 이 규칙의 대상이 아니고, 조용히 바꾸지도 않았다. 현재 파서는 TXT에서 NUL을 거절하지만 PDF·HWP 경로는 보장이 없다. 발생이 관측되면 별도 결정으로 다룬다.

## 10.5 API 통합 검증 결과

대상: 일회용 PostgreSQL 14.24(`127.0.0.1:54392`, trust 인증, 임시 디렉터리), DB `dask_test`. 운영 `dask`(5433)와 Docker(5432)에는 접속하지 않았다. 삭제 전 대상 식별은 `pg_support.assert_disposable_target`이 한다(loopback·운영 포트 거절·서버가 보고하는 DB명과 포트 일치·`dask` DB가 없는 클러스터).

| 검증 | 결과 |
|---|---|
| 같은 HTTP 여정(생성·목록·조회·질문·재생·충돌·owner 분리·후속 질문·삭제·삭제 후 조회)을 두 저장소에서 실행, 정규화 transcript 비교 | 동일(20개 이상 단계). `created_at` 원문도 둘 다 UTC `Z` 형식 |
| Assistant 응답 + CitationSnapshot 저장 | 메시지 2개, turn COMPLETED·claim 없음, 스냅샷 `position` 1..n이 API citation과 일치 |
| 같은 `turn_id` 재요청(재생) | 응답 동일, AI 재실행 없음 |
| 같은 `turn_id`·다른 query | 409 TURN_ID_CONFLICT |
| 같은 `turn_id` 6개 동시 요청 | AI 실행 정확히 1회, 응답은 200 또는 409 TURN_IN_PROGRESS, 메시지 USER+ASSISTANT 1쌍 |
| 서로 다른 turn 6개 동시 요청 | 전부 200, 메시지 12개, 각 답변이 자신의 질문 뒤에 위치 |
| AI 호출 중 삭제 | 삭제 204, 진행 중 chat은 404, 모든 테이블에 잔여 행 0(부활 없음) |
| owner 분리 | 403·빈 목록 — **논리적 분리이며 보안 인증 검증이 아니다**(FR-C02, NFR-S02) |
| 완료 transaction 내부 실패(DB trigger로 주입) | 500, 답변·스냅샷 0, turn FAILED·claim 없음, 질문은 남음. 같은 `turn_id` 재시도는 질문을 재사용하고 200 |
| AI 실패 | turn FAILED(PROCESSING 아님), 회복 후 같은 `turn_id` 재시도 200 |
| DB 중단(로컬 TCP 프록시 차단, 요청 **사이**) | 모든 라우트 500 INTERNAL_ERROR, 본문·로그에 질문·비밀번호 없음, `/health` 200, 복구 후 재시작 없이 정상. **claim~완료 사이에 끊으면** 그 turn은 PROCESSING으로 남고 같은 `turn_id` 재시도는 409다(ADR-017 §3, 2026-10-14 리뷰에서 추가 재현) |
| 서버 쪽에서 연결 종료(`pg_terminate_backend`) | `pool_pre_ping`이 투명하게 교체 |
| 접속은 받지만 응답이 없는 DB | `connect_timeout`(1초 설정)이 대기를 한정 |
| 다른 세션이 대화 행 잠금을 쥠 | `lock_timeout` 후 500(SQLSTATE 55P03), 그동안 `/health` 지연 없음, 해제 후 정상 |
| 테이블 잠금으로 문장 지연 | `statement_timeout` 후 500(57014) |
| 풀 고갈 | `pool_timeout` 후 500, 해제 후 정상 |
| 미마이그레이션·리비전 불일치·도달 불가 DB | 시작 실패, 서비스가 마이그레이션을 적용하지 않음, InMemory 대체 없음 |
| 앱 재생성(재시작에 준함) | 목록·상세·메시지·citation이 그대로, 재생은 AI 호출 없이 같은 응답, 이어서 새 질문·삭제 가능 |
| 로그 위생 | 성공·거절·모든 실패 경로를 DEBUG 레벨에서 실행해 json·text(traceback 포함) 형식을 검사: URL·비밀번호·질문·owner·SQL 조각 없음 |
| 변이 검사 | 대화 라우트를 `async def`로 되돌리면 이벤트 루프 테스트 실패, dispose를 빼면 수명주기 테스트 실패, 조용한 대체를 넣으면 시작 테스트 5개 실패 |

전체 `tests_app`(DB 포함): InMemory 기본과 `DASK_TEST_CONVERSATION_BACKEND=postgres` 모두 3241 passed, 10 failed, 64 skipped. 실패 10건은 M8-5 이전의 `origin/main`과 같은 건이다(`test_document_api` 멀티파트 8, `test_hybrid_runtime` 1, `test_openai_adapter` 1) — 이 변경과 무관하다.

## 10.6 이벤트 루프 — 라우트 변경

대화 5개 라우트가 `async def`였다. PostgreSQL 저장소의 호출은 동기 I/O이고 풀 대기·잠금 대기가 초 단위가 될 수 있어, 그대로 두면 한 요청의 잠금 대기가 `/health`를 포함한 모든 요청을 멈춘다. 일반 `def`로 바꿔 FastAPI 스레드풀에서 실행하게 했다(`chat`과 같은 이유). HTTP 계약은 같고, InMemory에는 스레드 hop만 더해진다. 테스트가 잠금 대기 중의 `/health` 응답 시간으로 이를 고정한다.

## 10.7 InMemory와 PostgreSQL의 알려진 차이 (M8-4 §9.2 갱신)

| 항목 | 결과 |
|---|---|
| `created_at` 오프셋 | **해소**: API는 두 저장소 모두 UTC `Z`로 출력한다(서비스가 UTC 시계를 쓰므로) |
| 입력의 NUL·lone surrogate | **해소**: 경계에서 400(§10.4) |
| 서버가 만든 텍스트(답변·발췌)의 NUL | 차이 유지: InMemory 저장, PostgreSQL 500·turn FAILED |
| 연산당 읽기 비용 | 차이 유지: PostgreSQL은 대화 전체를 읽는다(O(메시지 수)). 측정하지 않았다 |
| 재시작 | InMemory는 모두 사라짐. PostgreSQL은 유지 — 그래서 아래 Crash recovery가 새로 생긴다 |
| PROCESSING turn이 남는 경우 | **PostgreSQL에서만 존재**: 프로세스 사망, 그리고 프로세스 생존 중 `complete_turn`·`fail_turn`이 저장소 장애로 실패한 경우(ADR-017이 재현·대안 정리) |
| 잠금·문장·풀 대기 | InMemory는 해당 없음. PostgreSQL은 유한한 시간 뒤 500 |

그 밖의 관찰 결과(상태 코드·본문·순서·멱등성·citation)는 같다.

## 10.8 §9.4 결과

| # | 항목 | 결과 |
|---|---|---|
| 1 | Crash recovery | M8-5 시점: 미해결(ADR-017 Proposed). **M8-6: 해결 — ADR-017 Accepted·구현(§10 참조).** 운영 활성화 차단은 A-6로 유지 |
| 2 | NUL·surrogate | 해결(§10.4) — 서버가 만든 텍스트는 제외 |
| 3 | 락·문장 타임아웃 | 해결(§10.2) — 값은 잠정 |
| 4 | 풀 크기, URL 읽는 위치, 시작 시 리비전 확인 | 해결(§10.2–§10.3) |
| 5 | 운영 DB 적용 절차 | **미해결**(A-6) |

## 10.9 테스트 규모와 기존 테스트 수정

- 새 테스트 122개: 설정·입력 54(`test_conversation_store_config`), 입력 정책 19(`test_conversation_input_policy`, 두 백엔드에서 실행), API 통합 28(`test_postgres_api_integration`), crash 재현 3(`test_postgres_crash_recovery_gap`, 실제 프로세스 SIGKILL), 배선 계약 18(`test_postgres_wiring_contracts`).
- 기존 테스트 수정 3곳: `test_config`(`database_url`을 금지 목록에서 제거 — 그 결정이 닫혔다. URL 기본값 없음·`repr` 제외는 새 테스트가 고정), `test_postgres_conversation_repository`(`__all__`에 새 공개 심볼 2개), `test_postgres_migrations`(스키마 삭제 전 대상 식별 호출).


## 10.10 스키마 검증 범위와 환경 안전장치 (2026-10-14, M8-5 리뷰 보완)

M8-5 최종 리뷰의 P2 두 건을 닫는 변경이다. 도메인·`ConversationRepositoryPort`·마이그레이션·Crash recovery 정책은 바꾸지 않았다.

### 스키마 검증 (`verify_schema_revision` + `postgres_schema.py`)

`alembic stamp 0001`만 한 빈 DB도 통과하던 문제(리뷰에서 실험으로 확인)를 닫는다. 같은 읽기 전용 스냅샷(REPEATABLE READ, `READ ONLY`) 안에서 revision 행과 카탈로그 구조를 함께 본다. **읽기 전용이므로 실패한 DB는 그대로 남는다** — 서비스는 스키마를 만들지도 고치지도 않는다.

| 검사함 (`public` 스키마, 테이블 4개 — 2026-10-14 기록 당시. 0002 이후 5개, §11.2·§11.3) | 검사하지 않음 → 통과해도 무결성 증명이 아님 |
|---|---|
| 테이블 존재(일반 테이블; 뷰는 거절) | CHECK **식의 내용**. 이름·소속 테이블·검증 여부만 본다. 같은 이름으로 다른 조건을 다시 만든 CHECK는 통과한다(PostgreSQL 버전마다 `pg_get_constraintdef` 표기가 달라 고정 비교는 정상 DB를 거절하므로 하지 않았다) |
| 모든 열의 이름·타입·NOT NULL 여부, 상수 역할 열 3개가 stored generated인지 | 보조 인덱스(`ix_conversations_owner_created`는 성능용), 트리거, 규칙, 정책, 권한·소유자, 열 기본값 |
| 기본 키·UNIQUE·FOREIGN KEY 제약의 이름·테이블·열, FK의 참조 대상 열과 `ON DELETE`(CASCADE/NO ACTION) | 여분의 테이블·nullable 열·기본값 있는 열·제약(허용) |
| CHECK 제약 19개의 존재·소속 테이블, 모든 제약이 validated인지 | 행 데이터 |
| 명세에 없는 NOT NULL·기본값 없는 열(INSERT를 깨뜨림) | 서로 다른 DB 사이의 동일성 |
| 어댑터의 **비한정** 테이블 이름이 검증한 `public` 테이블로 해석되는지(`search_path`) | |

`search_path`: 어댑터 SQL은 비한정 이름을 쓴다. `public`만 검증하면, 앞선 스키마에 같은 이름의 다른 테이블이 있어도 통과하면서 어댑터는 그 테이블을 읽는다. 그래서 비한정 이름과 `public.<이름>`이 같은 객체인지 비교한다. `alembic_version`은 `public.`으로 한정해 읽는다. 스키마 이름 `public`은 마이그레이션 0001과 테스트 하니스의 전제다.

메시지는 테이블·열·제약 이름과 카탈로그 타입명만 담고 URL·호스트·사용자·값은 담지 않는다. 최대 12건까지만 나열한다.

### 환경 안전장치 (3중)

`DASK_ENVIRONMENT`의 기본값이 `local`이므로 환경변수를 빠뜨린 운영 직접 실행이 허용 목록을 통과할 수 있었다. 그리고 환경 문자열과 URL은 함께 틀릴 수 있어 "local이라서 운영 DB가 아니다"는 성립하지 않는다.

| # | 장치 | 막는 것 | 위치 |
|---|---|---|---|
| G1 | `DASK_CONVERSATION_STORE=postgres`이면 `DASK_ENVIRONMENT`가 **명시(비어 있지 않음)** 되어야 한다 | 변수 누락이 `local`로 대체되어 통과 | `load_settings` — `create_app()`/`create_openai_app()`와 preflight가 모두 이 경로 |
| G2 | `environment`가 허용 목록(`local`/`test`/`production`)에 없으면 거절. **[M11-5-10 이전에는 `local`/`test`만, `production`도 거절했다]** | `staging`·오타 | `Settings` |
| G3 | **DB가 자기 환경을 선언**해야 한다: DB 전체 설정 `dask.environment`가 프로세스 환경과 같아야 한다 | 환경 문자열과 URL이 둘 다 틀려 운영 DB를 가리키는 경우 | `verify_database_environment`, 시작 시 스키마 검증보다 먼저 |

G3 설계: 비운영 DB를 만드는 사람이 한 번 `ALTER DATABASE <이름> SET dask.environment = 'test';`(또는 `'local'`)를 실행한다. 운영 DB에는 이 표식이 없으므로 URL이 운영 DB를 가리키면 `SELECT` 한 번 뒤에 거절된다. 표식은 `pg_db_role_setting`의 **DB 전체 설정**에서 직접 읽는다. `current_setting` 하나만 보면 `ALTER ROLE … SET`(역할을 따라 모든 DB로 이동)이나 세션 옵션(`-c dask.environment=…`)이 표식을 흉내 낼 수 있어서이며, 둘 다 테스트로 거절됨을 확인했다. 실제 운영 DB 주소·포트·이름은 코드에 없다.

시작 순서: 설정 로드(G1·G2) → 엔진 생성 → G3 → 스키마 → 서비스. 어느 단계가 실패해도 엔진은 dispose되고 InMemory로 대체되지 않는다.

### 한계 — 애플리케이션이 할 수 없는 것

- 애플리케이션은 어떤 DB가 "운영"인지 **독립적으로 알 수 없다.** G3는 "DB가 비운영이라고 선언했는가"를 볼 뿐이며, 운영 DB에 누군가 `dask.environment = 'test'`를 설정하면 통과한다. `DASK_ENVIRONMENT`도 여전히 운영자가 주는 문자열이다.
- 표식 확인을 위해 프로세스는 **한 번 연결**한다(읽기 한 번). 연결 자체를 막는 것은 DB·네트워크 쪽 일이다.
- 호출자가 `conversations=`로 직접 만든 저장소를 `create_app`에 넘기는 경로는 호출자 소유이므로 위 장치를 거치지 않는다(코드 경로이며 배포 진입점이 아니다).
- 허용 환경 확대(`POSTGRES_ENVIRONMENTS`)는 **A-6 승인과 함께 하는 코드 변경**이라고 이 절은 적었다. **[2026-10-23, M11-5-10]** 그 코드 변경은 *준비*됐다(§12): production이 허용 목록에 들어갔고, 그 대가로 §12의 조건이 코드로 강제된다. 승인은 주어지지 않았다 — 이 변경을 병합하는 것은 승인이 아니며, 운영 서비스는 `DASK_CONVERSATION_STORE=postgres`가 설정되기 전까지 in-process 저장소로 돈다. 병합 시점과 A-6 승인 시점의 관계는 §12.4의 규칙을 따르며 승인자가 정한다. 설정으로 푸는 키는 없다.

### DB 계정·배포에서 필요한 보호 조치 (운영 DB 적용 A-6 때 운영자가 수행; 이 변경은 운영 DB를 건드리지 않았다)

1. **운영 DB에 명시적 표식**: `ALTER DATABASE dask SET dask.environment = 'production';`. 값이 `production`이면 어떤 비운영 프로세스와도 일치하지 않아 거절된다(표식 없음과 같은 결과이되 의도가 기록된다). 비운영 DB에는 `test`/`local`만 부여한다. **[M11-5-10]** 이 표식은 이제 production 프로세스가 *요구*하는 값이기도 하다(§12). `deploy/postgres/01_provision.sql`이 리터럴 `production`으로만 설정하고, 다른 값의 표식이 있는 DB는 거절한다.
2. **접속 권한 분리**: 개발·테스트 역할은 운영 DB에 `CONNECT`가 없어야 한다(`REVOKE CONNECT ON DATABASE dask FROM PUBLIC` 후 운영 서비스 역할에만 부여). `pg_hba.conf`로 (사용자, DB, 출발지) 조합을 제한한다. 운영 자격 증명은 개발 환경 파일에 두지 않는다.
3. **런타임 역할 최소권한**: 서비스 역할은 4개 테이블(0002 이후 5개: `structured_result_snapshots` 포함, §11.3)의 `SELECT/INSERT/UPDATE/DELETE`와 `alembic_version`의 `SELECT`만 가진다. DDL·마이그레이션은 별도 소유자 역할이 한다. 이렇게 하면 시작 검증은 그대로 동작하고(일회용 클러스터에서 확인), 잘못 가리킨 프로세스가 `DROP SCHEMA`/`CREATE`를 할 수 없다(`InsufficientPrivilege`, 같은 실험). **[M11-5-10]** 이 항목은 스크립트(`deploy/postgres/`)가 만들고, production 프로세스는 시작할 때마다 `verify_production_runtime`으로 확인한다 — 소유자·superuser·`CREATE` 권한이 남은 역할로는 시작하지 않는다(§12).
4. **네트워크**: 운영 PostgreSQL은 서비스 호스트의 loopback/전용 소켓에서만 수신하고, 개발 머신에서 운영 DB로 가는 경로(포트 포워딩·터널)를 열지 않는다. 일회용 테스트 클러스터는 별도 포트·별도 디렉터리를 쓴다.
5. **환경 파일**: `/etc/dask/dask.env`는 root 소유·0600 **[2026-10-22 충돌 기록: `deploy/README.md`는 `0640 root:<service-group>`을 설치하도록 하고 실제 파일도 0640이다. 어느 쪽으로 할지는 결정되지 않았다(Open) — 선택지와 영향은 `deploy/postgres-activation-readiness.md` §6]**, 저장소에는 `DASK_DATABASE_URL`을 채우지 않는다(이미 `deploy/dask.env.example`에 명시). 운영 호스트의 preflight(`ExecStartPre`)는 `production` 필수와 postgres 거절을 이미 포함한다.

### 검증

신규 테스트 `tests_app/test_postgres_startup_safety.py` 66개(일회용 클러스터)와 `test_deploy_preflight.py` 3개: 정상 DB 통과, 빈 DB·revision만 있는 DB·테이블 4종 각각 삭제·뷰 대체·열 누락/타입/NULL성/생성열/PK/UNIQUE/FK(누락·CASCADE 소실)/CHECK(누락·NOT VALID)·필수 여분 열 거절, 여분 테이블·nullable 열 허용(범위 고정), CHECK 식 비교 안 함(한계 고정), `search_path` 가림·타 스키마, 거절된 DB의 카탈로그 불변과 읽기 전용 트랜잭션, 표식(없음·다른 환경·역할 수준·세션 옵션·값 비노출), 설정(환경 누락/공백·허용 외 환경 6종·URL 누락), preflight 없이 `create_app()`/`create_openai_app()` 직접 실행(연결 전에 중단, 엔진 미생성), 검증 실패 시 엔진 해제(`pg_stat_activity`), 모든 실패 경로 로그에 URL·비밀번호·호스트·DB명 없음. 변이 검사 5종(스키마 검사 제거, 표식 검사 제거, G1 제거, 해석 검사 제거, 읽기 전용 제거)이 모두 테스트로 잡힌다.

---

# 11. 구조화 답변 — Alembic 0002 (R1, 2026-10-19)

> 이 절은 새 ADR이 아니라 이 ADR의 **스키마 범위 추가 기록**이다. 결정과 근거는 `docs/design/structured-lookup-response-contract.md`(승인됨)이며, 외부 계약은 `api-specification.md` §5.4, 도메인 규칙은 `System-Architecture.md` §6 · §30이 소유한다.

## 11.1 무엇이 바뀌었나

리비전 `0002`(`migrations/versions/0002_structured_result_snapshots.py`)는 0001의 상위 집합이다.

- `ck_messages_result_type`이 `'STRUCTURED_ANSWER'`도 허용한다.
- 테이블 `structured_result_snapshots`(메시지당 최대 1행, 메시지와 함께 삭제, 원천에 대한 FK 없음)가 구조화 답변의 출처·시각·payload를 보존한다. `citation_snapshots`와 같은 원칙이다 — 스냅샷은 이력이다.
- 행 수준 cardinality(`STRUCTURED_ANSWER` ⇒ 스냅샷 1개·citation 0개, 다른 유형 ⇒ 스냅샷 0개)는 CHECK로 표현할 수 없다. `complete_turn`의 단일 트랜잭션과 복원 시 `AssistantResult` 재검증이 지킨다(§3의 citation과 같은 한계).
- `kind`·`status`·`freshness`의 값 목록은 CHECK에 넣지 않았다. 기능이 늘 때마다 마이그레이션을 만들지 않기 위함이며, 값의 의미는 Conversation이 아니라 생산자와 외부 계약의 것이다.

## 11.2 시작 시 검증 (§10.10 갱신)

`EXPECTED_SCHEMA_REVISION`은 `"0002"`다. 서비스는 **정확히 그 리비전**만 받아들인다(§10.10의 "정확히 지원하는 리비전" 규칙 그대로).

- 0001 DB는 새 릴리스가 거부한다: **마이그레이션을 먼저, 배포를 나중에** 한다.
- 이전(0001용) 릴리스는 0002 DB를 거부한다("검토되지 않은 더 새로운 리비전"). 따라서 릴리스를 되돌리려면 먼저 `alembic downgrade 0001`이 필요하다. 구조화 답변이 하나라도 저장되어 있으면 다운그레이드는 **거부**된다(데이터를 지우거나 다른 유형으로 바꾸지 않는다).
- 스키마 검증(`postgres_schema`)은 새 테이블·컬럼·제약을 확인한다. CHECK의 식은 여전히 비교하지 않지만, **`ck_messages_result_type` 하나만** 부분 문자열(`STRUCTURED_ANSWER`)로 확인한다 — 0002를 주장하면서 0001의 제약을 남긴 DB가 시작 시점에 걸러진다.
- 0001 DB에 이 어댑터를 직접 붙이면 읽기 단계에서 실패하며(없는 테이블), 구조화 답변을 저장하지 않는다.
- 릴리스 롤백의 전체 표(0001용 릴리스, PostgreSQL 이전 릴리스, ADR-017 이전 릴리스)는 §11.5다.

## 11.3 운영 DB 적용(A-6)에서 달라지는 점

테이블이 4개가 아니라 **5개**다. §10.10의 "런타임 역할 최소권한"은 `structured_result_snapshots`에도 같은 `SELECT/INSERT/UPDATE/DELETE`를 부여하는 것으로 읽는다(UPDATE는 현재 쓰이지 않는다). 운영 DB는 아직 건드리지 않았으며, PG 활성화 전에 0001·0002를 함께 적용하면 운영 데이터 이행이 없다.

## 11.4 검증

`tests_app/test_postgres_migrations.py`(0001→0002 상위 집합, 0001 DB의 구조화 메시지 거부, 스냅샷 제약, 다운그레이드 거부·복원), `test_postgres_startup_safety.py`(0002 드리프트, 0001 DB 거부), `test_conversation_repository_contract.py`(두 저장소의 구조화 왕복·재생·삭제·무작위 차등), `test_structured_answer_api.py`.

## 11.5 롤백 제약 (2026-10-22 문서 정정, M8-9 — 새 결정이 아니라 위 사실의 정리)

운영 DB는 아직 건드리지 않았다. 아래는 코드·시험이 이미 고정한 동작을 롤백 관점으로 모은 것이며, 절차는 `deploy/postgres-activation-readiness.md` §4가 소유한다.

| 되돌리려는 대상 | DB가 0002이고 PostgreSQL 저장소를 쓰는 동안 | 근거 |
|---|---|---|
| 같은 리비전(0002)을 아는 이전 릴리스 | 가능. 데이터·스키마는 그대로다 | `EXPECTED_SCHEMA_REVISION == "0002"` |
| 0001만 아는 릴리스(M8-6 시대 빌드) | **시작 거부**("검토되지 않은 더 새로운 리비전"). 먼저 `alembic downgrade 0001`이 필요한데, 구조화 답변이 하나라도 저장돼 있으면 downgrade가 **거부**된다(아무것도 지우지 않음). 저장돼 있지 않아도 downgrade는 `structured_result_snapshots`를 지운다 | `test_postgres_wiring_contracts.py`, `test_postgres_migrations.py`(0002 downgrade 거부·복원), `test_postgres_startup_safety.py` |
| PostgreSQL을 모르는 릴리스(현재 운영 릴리스 포함) | 시작은 **성공하는 것으로 읽힌다**(옛 릴리스 코드를 읽어 확인했고 실행해 보지는 않았다). 설정 읽기가 모르는 `DASK_*` 변수를 거절하지 않으므로 `DASK_CONVERSATION_STORE=postgres`는 조용히 무시되고, 서비스는 비어 있는 메모리 저장소로 건강하게 뜬다. DB의 대화는 그대로 남지만 조회되지 않고, 그 뒤 만든 대화는 재시작에서 사라진다 | 옛 릴리스 `config.py`에 해당 키 없음, 옛 `smoke.py`는 `/health`만 확인 |
| ADR-017 이전 PostgreSQL 릴리스(락·시작 시 복구 없음) | 금지. PROCESSING turn이 영구히 남는다 | ADR-017 §10.10, readiness §4 |
| 데이터 상태 | `downgrade base`는 모든 데이터를 지운다(테스트 DB 전용). 시점 되돌리기는 백업을 **새 빈 DB**에 복원하고 URL을 바꾸는 것뿐이며, 그 뒤의 대화는 사라진다 | §6 항목 5, readiness §9 |

결론: 활성화 뒤에는 **앞으로만 간다**(0002 릴리스 사이의 이동). "이전 릴리스로 되돌리기"를 PostgreSQL 이전 릴리스로 하면 장애가 눈에 보이지 않는 채로 대화가 비는 것처럼 보인다. 새 릴리스의 시작 로그 `chat runtime assembled`의 `conversation_store` 값이 `postgres`인지 매번 확인한다.

---

# 12. Production 허용 준비 — 코드·시험·역할 스크립트 (2026-10-23, M11-5-10)

> 이 절은 **A-6을 승인하지 않는다.** 운영 `dask` DB(포트 5433)에는 접속하지도, 마이그레이션을 실행하지도 않았고, 실행 중인 `dask.service`와 `/etc/dask/dask.env`는 바꾸지 않았다. 모든 검증은 일회용 PostgreSQL 14 클러스터와 그 안의 `*_test` DB에서 했다. 절차의 소유자는 `deploy/postgres-activation-readiness.md` §12와 `deploy/postgres/README.md`다.

## 12.1 무엇이 바뀌었나

| 변경 | 위치 |
|---|---|
| `POSTGRES_ENVIRONMENTS`가 `("local", "test", "production")`. 비운영 둘과 운영 하나를 이름 있는 상수로 나눴다 | `composition_root/config.py` |
| production URL 규칙(`_validate_production_database_url`): 같은 호스트의 loopback/소켓만, 호스트 하나, 역할·DB 이름 명시, `hostaddr` 금지, `host=`는 빈 authority의 소켓 경로일 때만. 메시지는 URL·호스트·역할을 인용하지 않는다 | `config.py` (preflight도 같은 경로) |
| 시작 시 `verify_production_runtime`: 서버가 URL의 DB 이름·포트(TCP면 loopback 주소)를 보고하는지, 연결 역할이 런타임 역할인지 | `infrastructure/persistence/postgres_production_guard.py`, `wiring.build_conversation_store` |
| 역할·권한·표식 SQL (점검 + 3단계) | `deploy/postgres/00_inspect.sql`, `01_provision.sql`, `02_grants.sql`, `03_verify.sql` (기존 DB 인수는 §12.6) |

시작 순서: 설정(G1·G2·URL 규칙) → 엔진 → 표식(G3) → 스키마 `0002` → **(production만) 대상·역할 검증** → 인스턴스 락 → 복구. 새 검증은 락과 복구 *앞*이다: 복구는 쓰기이므로, 스키마를 바꿀 수 있는 역할이 여기까지 오지 못하게 하려는 것이다(시험: 과권한 역할이 시작하면 멈춘 PROCESSING turn이 그대로 남고 락이 잡히지 않는다).

## 12.2 §10.10과의 관계 — 유지한 것, 바꾼 것

| §10.10의 안전 조건 | 상태 |
|---|---|
| G1 `DASK_ENVIRONMENT` 명시 | **유지**. production에도 적용 |
| G2 허용 목록(fail closed) | **유지**하되 목록에 production 추가. `staging`·오타는 계속 거절 |
| G3 DB가 자기 환경을 선언 | **유지**, 같은 코드. 의미는 양방향이 됐다: production 프로세스는 `production` 표식을 요구하고, `local`/`test` 프로세스는 그 DB를 거절한다. 표식 없음·`test`/`local`/오타 표식은 production 프로세스가 거절한다 |
| 보호 조치 1 (`production` 표식) | **유지**. 스크립트가 리터럴로만 설정 |
| 보호 조치 2 (`CONNECT` 분리) | 스크립트(`PUBLIC`에서 회수, 두 역할에만 부여)가 만든다. `pg_hba.conf`는 카탈로그에 없어 스크립트도 앱도 볼 수 없다 — 운영자가 직접 읽는다 |
| 보호 조치 3 (런타임 역할 최소권한) | **강화**: 스크립트가 만들고 앱이 시작 때마다 확인한다 |
| 보호 조치 4·5 (loopback, 환경 파일) | URL이 loopback/소켓이어야 하는 것은 코드가 강제한다. 터널, 파일 모드는 코드 밖(§12.3) |
| "허용 환경 확대는 설정이 아니라 코드 변경" | **유지**. 새 설정 키는 없고 우회 경로도 없다 |

## 12.3 코드가 하지 않는 것

- 어떤 DB가 "운영"인지 알지 못한다. 표식을 *올바른 사람이 올바른 DB에* 붙였는지는 승인 기록과 운영자의 일이다.
- 로컬 호스트에서 끝나는 터널이 포트 번호를 유지하면 감지하지 못한다. 컬럼 수준 권한, 기본 권한, 함수 `EXECUTE`는 보지 않는다.
- 서비스가 `dask` 계정으로 도는지, `dask.env` 모드가 무엇인지(readiness §6.1)는 확인하지 않는다 — 단위 파일과 설치 절차의 일이다.
- 비밀번호는 스크립트·코드·로그 어디에도 없다. 역할 생성 뒤 `\password`로 대화식 설정(또는 소켓 peer 인증, readiness §6.1 D — 검증하지 않았다).

## 12.4 승인과 병합의 관계 (승인자가 정할 것)

§10.10 한계 절은 허용 목록 확대를 "A-6 승인과 함께 하는 코드 변경"이라고 적었다. 이 변경은 코드를 *먼저* 준비한다. 이것이 안전한 이유와 그 한계:

- 이 코드를 가진 릴리스도 `DASK_CONVERSATION_STORE`가 없으면 in-process 저장소로 돈다. 현재 운영 릴리스는 PostgreSQL 코드 자체가 없다(readiness §11, 행 18).
- 허용은 §12.1의 모든 조건과 함께일 때만 작동하고, 어느 하나라도 빠지면 시작이 실패한다(조용한 대체 없음).
- **규칙(이 ADR이 병합 시점에 대해 말하는 것은 이것 하나다)**:
  1. 병합은 A-6 승인이 아니다. A-6이 승인하는 행위는 운영 `dask.env`에 `DASK_CONVERSATION_STORE=postgres`(와 런타임 역할 URL)를 넣고 재시작하는 것이다. 이 문서는 그때까지 A-6을 Open으로 둔다.
  2. 승인자가 §10.10 한계 절의 "A-6 승인과 함께 하는 코드 변경"을 *승인 전에는 병합하지 않는다*로 읽으면, PR을 병합하지 않고 둔다(draft 유지). 이 경우 §10.10의 문구는 그대로 지켜지고 이 ADR의 §12는 PR 안의 제안으로 남는다.
  3. 승인자가 *병합은 허용하되 활성화만 승인 대상*으로 읽으면, 병합해도 되고 이 절(1)이 그 근거다. 어느 쪽이든 변수가 설정되기 전에는 운영이 in-process 저장소로 돈다.
  4. 어느 쪽인지는 승인자가 PR에 남긴다. 이 변경 자체는 어느 쪽도 선택하지 않는다.

## 12.5 검증

`tests_app/test_postgres_production_guard.py`: 정적 계약(스크립트의 테이블 목록 = `REQUIRED_TABLES`, 리비전 리터럴 = `EXPECTED_SCHEMA_REVISION`, 표식 리터럴은 `production`뿐, 비밀번호·URL 없음), 일회용 클러스터에서 세 스크립트로 만든 역할 쌍, 17가지 권한 이탈(앱 가드와 `03_verify.sql`이 둘 다 거절하고 스크립트 재실행이 복구), 소유자·superuser·포트 불일치·DB 이름 불일치, 과권한 역할의 시작이 락과 복구 앞에서 멈춤, 표식·리비전 거절, 스크립트 자체의 거절(DB·포트·표식·잔여 객체·소유 관계·실행 역할·리비전)과 멱등성, 런타임 역할이 스키마·리비전·표식을 바꾸지 못함(SQLSTATE 42501). 변이 검사: 와이어링에서 `verify_production_runtime` 호출을 빼면 시험 3개가 실패한다. 설정 규칙은 `test_conversation_store_config.py`, preflight는 `test_deploy_preflight.py`.

검증하지 못한 것: 운영 클러스터(권한·`pg_hba.conf`·서버 설정), 실제 풀러, 소켓 peer 인증, `dask` 계정으로 도는 systemd 단위.

## 12.6 기존 DB 소유권 이전과 검증 보강 (2026-10-23, M11-5-10 코드 리뷰)

> 여전히 A-6을 승인하지 않는다. 운영 DB(5433)에는 접속하지 않았고 모든 검증은 일회용 클러스터에서 했다. 절차의 소유자는 `deploy/postgres/README.md`("Existing database")와 `deploy/postgres-activation-readiness.md` §13이다.

- **발견**: 운영 `dask` DB의 소유자가 장래 런타임 역할(`dask_app`)이라고 보고된다(§2 항목 5; 이 세션이 확인한 사실이 아니다). 첫 `01_provision.sql`은 "런타임 역할이 DB를 소유한다"에서 중단하고 수동 `ALTER DATABASE … OWNER`만 안내했다. 그것만으로는 `public` 스키마와 테이블이 옛 소유자에게 남아 애플리케이션 가드가 거절한다.
- **변경**: `01`이 한 트랜잭션 안에서 DB·`public`·Conversation 테이블을 소유자(migrator) 역할로 옮길 수 있다 — 단 `-v adopt_runtime_ownership=yes`일 때만, 그리고 트랜잭션 안의 사후 조건("런타임 역할이 이 DB에서 아무것도 소유하지 않는다")이 거짓이면 전체를 되돌린다. `REASSIGN OWNED`/`DROP OWNED`는 쓰지 않는다(둘 다 클러스터 전체 DB에 작용). 읽기 전용 `00_inspect.sql`과 `-v dry_run=yes`(같은 경로를 실행한 뒤 롤백)로 결과를 먼저 본다.
- **클러스터 전역 영향**: 기존 역할의 속성(`SUPERUSER`/`CREATEDB`/…)·멤버십 회수는 그 역할을 쓰는 모든 DB와 서비스에 닿는다. 이제 `-v accept_existing_role_changes=yes` 없이는 중단하고, 회수 목록과 그 역할이 쓰이는 다른 DB를 오류에 적는다. `PUBLIC`의 `CONNECT` 회수로 접근을 잃는 다른 비-superuser 세션이 있으면 `-v accept_other_roles_lose_access=yes` 없이는 중단한다. 다른 DB의 소유권은 건드리지 않는다. 다른 서비스가 `dask_app`을 쓴다면 이름을 재사용하지 말고 새 런타임 역할을 만든다.
- **검증 보강**(코드): production URL은 `host=` 소켓 디렉터리를 하나의 정규화된 절대 경로로만 받고(쉼표로 호스트 목록을 덧붙이는 우회를 막는다), 허용 파라미터를 `host`/`port`/`sslmode`/`passfile`로 제한한다(`service`, `options` 등 거절). 가드는 서버의 `port` 설정으로 포트를 비교하고(소켓 포함), `session_user`가 `current_user`·URL 사용자와 같아야 하며(`options=-c role=…`로 바꾼 세션을 거절), `pg_shdepend`로 함수·타입 등 다른 소유 객체도 거절한다. `03_verify.sql`이 같은 조건을 본다.
- **검증**: `tests_app/test_postgres_existing_database_takeover.py`(격리 DB에서 DB·스키마·테이블 소유 조합 5가지, 데이터 보존, 드라이런·멱등·중도 실패 롤백, 외부 데이터/스키마/함수/기본 권한/역할 설정에서의 중단, 속성·멤버십·다른 DB·접속 중인 역할의 인정 요구)와 `test_postgres_production_guard.py`·`test_conversation_store_config.py`의 추가분.

## 12.7 전용 Runtime 역할, 직접 권한, 소켓 디렉터리 (2026-10-23, M11-5-11)

> A-6은 여전히 Open이다. 운영 DB는 건드리지 않았고 검증은 일회용 클러스터에서만 했다. 절차는 `deploy/postgres/README.md`("Reuse `dask_app` or a dedicated runtime role?")와 readiness §14가 소유한다.

- **전용 Runtime 역할 방안이 실행 불가능했다.** §12.6의 `01`은 *Runtime 역할이* 소유한 것만 옮겼다. 제3의 역할(옛 `dask_app`)이 DB를 소유하면 `01`을 통과하고 `02`에서 실패하며 DDL 가능한 소유자가 남았다. 이제 `01`은 이름을 모르는 비-superuser 소유자에서 중단하고, `-v legacy_owner=<역할>`로 지목한 역할의 소유물을 같은 방식(트랜잭션, 사후 조건)으로 옮긴다. 그 역할 자체는 변경하지 않는다. 재사용(A)과 전용 역할(B)의 비교는 README에 있다. 의심스러우면 B가 기존 역할을 바꾸지 않는 안전한 쪽이다.
- **`03_verify.sql`**: DB·`public`·테이블·**컬럼**에 owner/migrator/runtime 이외의 역할이 직접 가진 권한을 실패로 본다. 자동 회수는 하지 않는다(다른 서비스의 것일 수 있다).
- **소켓 디렉터리**: `/tmp`·`/var/tmp`·`/dev/shm` 아래는 설정이 거절한다(누구나 소켓 파일을 만들어 DB로 가장할 수 있다). `ExecStartPre` preflight가 실제 디렉터리를 확인한다 — 심볼릭 링크 해석 후 root/`postgres` 소유, world-writable 아님, sticky 없는 world-writable 상위 디렉터리 없음.
- **`00_inspect.sql` 결함 수정**: 마이그레이션 전 DB에서 `alembic_version` 조회가 파싱 오류였다.
