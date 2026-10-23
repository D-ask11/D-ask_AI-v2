# ADR-017 — Conversation Turn Crash Recovery

# 1. Status

```
Decision status: Accepted (2026-10-14). R2′ + R1 채택. 승인 내용은 §10.1.
Implementation status: M8-6에서 구현·테스트했다(§10). 시작 시 단일 인스턴스 락 + 시작 시 복구 +
                       락 손실 시 fail-closed + 운영자 CLI. 스키마·포트·도메인은 바꾸지 않았다.
Production activation: 허가되지 않았다. ADR-016 A-6(별도 승인)이 남아 있다. [M8-6 당시 `Settings.POSTGRES_ENVIRONMENTS`가
                       코드로 막았다(§10.10). 2026-10-23(M11-5-10)부터 코드는 production을 ADR-016 §12의 조건 아래
                       받아들이지만 승인은 아니다.]
```

- 범위: 영속 저장소에서 **프로세스가 claim을 쥔 채 죽었을 때** `PROCESSING` turn을 어떻게 다룰지.
- ADR-016 §8의 **A-4는 이 ADR로 결정이 닫혔다.** 구현 검증의 완료 여부는 결정과 별도로 §10.8에 기록한다.
- 이 ADR은 다음을 바꾸지 않는다: `ConversationRepositoryPort`, `Conversation`의 상태 전이, claim token 계약, NFR-R03 멱등성 표, Alembic 0001. 외부에서 관찰되는 변화는 하나다 — 재시작 뒤 같은 `turn_id` 재시도가 `409` 대신 처리된다(§10.6). 승인에 따라 바뀐 canonical 문서는 §10.7이다.
- **TTL, claim 탈취, 자동 재할당(R3·R4)은 구현하지 않았고 이번 범위에서 제외됐다.** `persistence-design.md` §7은 이를 여전히 선행 승인이 필요한 별도 결정으로 둔다.

> §2–§5는 **결정 시점의 문제 서술·재현·대안 비교**다. 읽는 시점의 현재 동작은 §10이다.

---

# 2. 문제

InMemory 저장소에서는 프로세스 재시작이 모든 turn 기록을 함께 지웠다. System-Architecture §33은 이렇게 쓴다.

> claim 요청 이후의 어떤 실패도 … 그 시도가 가진 claim을 FAILED로 해제한다. 따라서 영구 PROCESSING turn은 남지 않는다.

이 문장은 **해제 호출(`ChatUseCase`의 `except BaseException` → `fail_turn`)이 성공하는 경우**에만 참이다. 해제가 실행되지 않거나 실패하는 경로는 두 가지다.

1. **프로세스 사망**: `SIGKILL`·OOM·정전·커널 패닉으로 죽으면 해제 코드는 실행되지 않는다.
2. **프로세스 생존 중 저장소 장애 (2026-10-14 M8-5 리뷰에서 재현, §3)**: claim은 커밋됐고 AI 호출이 끝났는데 `complete_turn`이 실패하고, 같은 저장소에 대한 `fail_turn`도 실패한다(DB 단절, 풀·락·문장 타임아웃). `_release`는 best effort이며 예외를 삼킨다. 프로세스는 계속 살아 있다.

PostgreSQL은 커밋된 `PROCESSING + claim_token`을 보존하므로 두 경우 모두 그 turn은 남는다 — 1은 재시작 뒤에도, 2는 **재시작 없이** 남는다. 이 ADR의 초안은 1만 적었고, 그 결과 §5의 R2′가 2를 덮지 못한다는 점을 놓쳤다(§5, §8).

**영향의 형태**
- 같은 `turn_id`(같은 query) 재요청은 `IN_PROGRESS` → `409 TURN_IN_PROGRESS`를 **끝없이** 받는다. 클라이언트가 같은 `turn_id`로 재시도하라는 계약(NFR-R03)을 따를수록 갱신되지 않는 실패를 본다.
- 다른 query로 같은 `turn_id`를 보내면 `409 TURN_ID_CONFLICT`다. 복구가 아니다.
- 해당 USER 메시지는 답변 없이 영구히 남는다(§33 Invariant 21의 의도된 흔적과 구별되지 않는다).

**영향이 아닌 것**
- 대화 전체나 다른 turn은 막히지 않는다. 새 `turn_id`는 정상 동작한다.
- 답이 없는 turn은 completed exchange가 아니므로 이후 질문의 Context에 들어가지 않는다(§42.2).
- DB 락은 연결과 함께 풀린다. 행 잠금이 남지 않는다.
- 대화를 삭제하면 stuck turn도 함께 사라진다.

---

# 3. 재현 (결정 전에 확인된 사실)

`tests_app/test_postgres_crash_recovery_gap.py`(결정 전 이름; M8-6에서 `test_postgres_crash_recovery.py`로 바꾸고 `KNOWN GAP` 단언을 결정된 동작으로 교체했다, §10.8) — 실제 자식 프로세스가 실제 앱(`create_openai_app`, PostgreSQL 저장소)을 띄우고 첫 LLM 호출에서 스스로 `SIGKILL`한다. 일회용 클러스터(`127.0.0.1:54392`, `dask_test`)에서만 실행했다.

| 단계 | 관찰 |
|---|---|
| 자식 사망 | 종료 코드 −9 |
| DB 상태 | `turns`: `PROCESSING`, `claim_token` 존재 1행 / `messages`: USER 1, ASSISTANT 0 |
| 락 | `SELECT … FOR UPDATE NOWAIT`가 즉시 성공(행 잠금은 연결과 함께 사라짐) |
| 새 프로세스에서 같은 `turn_id` 재시도 3회 | 매번 `409 TURN_IN_PROGRESS`, 상태 불변 |
| 같은 `turn_id` + 다른 query | `409` |
| 새 `turn_id` | `200`, 메시지 `[USER, USER, ASSISTANT]` |
| 대화 삭제 | `204`, `turns` 0행 |
| 비교: InMemory | 재시작하면 대화 자체가 `404`(claim도 함께 사라짐) |

**두 번째 재현 — 프로세스는 죽지 않는다** (`test_a_database_fault_between_claim_and_completion_strands_the_turn_in_a_live_process`): 앱은 PostgreSQL 저장소로 동작하고, 테스트의 LLM이 첫 생성 호출이 끝나는 순간 로컬 TCP 프록시를 닫아 DB를 끊는다(claim은 이미 커밋됨).

| 단계 | 관찰 |
|---|---|
| 요청 | `500 INTERNAL_ERROR`. 로그에 `chat turn release failed`(`fail_turn`도 같은 DB에 실패) |
| DB 복귀 후, **같은 프로세스**, `/health` | `200` |
| `turns` | `PROCESSING` 1행 (재시작 없음) |
| 같은 `turn_id` 재시도 | `409 TURN_IN_PROGRESS` |
| 새 `turn_id` | `200` |

즉 stuck turn은 크래시가 필요 없다. DB 단절뿐 아니라 `complete_turn`/`fail_turn` 도중의 풀·락·문장 타임아웃(`Settings` 기본 5s/5s/10s)도 같은 결과를 낼 수 있다(타임아웃 경로는 이 재현에서 따로 확인하지 않았다 — **추정**). 발생 빈도는 측정하지 않았다.

운영 활성화는 이 상태가 풀릴 때까지 `Settings`가 막는다(`POSTGRES_ENVIRONMENTS = ("local", "test")`, `test_conversation_store_config.py`). *[M8-6 시점의 기록. 2026-10-23부터 목록에 production이 있다 — ADR-016 §12. 이 상태(영구 PROCESSING)는 ADR-017로 풀렸다.]*

**프로세스가 죽을 수 있는 경로 (이 저장소의 사실)**: `deploy/systemd/dask.service.in`은 `KillSignal=SIGTERM`, `TimeoutStopSec=120s`, `Restart=on-failure`, 단일 worker다. 정상 종료(SIGTERM)는 uvicorn이 진행 중 요청을 끝낼 시간을 주지만 120초를 넘기면 SIGKILL이다. 그 밖에 OOM kill, GPU·드라이버 장애, 호스트 정전이 있다. 발생 빈도는 측정하지 않았다.

**정당한 PROCESSING의 길이 (상한 근거)**: claim은 `begin_turn`부터 `complete_turn`까지 쥔다. 그 사이에 contextualization LLM 호출과 generation LLM 호출이 각각 `generation_timeout_seconds`(기본 60초, 재시도 없음)까지 걸리고, 그 앞뒤에 임베딩·검색(·reranker)이 있다. 따라서 정당한 최댓값은 대략 120초에 검색 시간을 더한 값이다 — **측정하지 않은 추정**이다. 후보 B·C의 TTL은 이 상한보다 길어야 하는데, 실제 분포가 없다.

---

# 4. 제약 (canonical 문서가 이미 정한 것)

1. **Claim token 계약(§33)**: 시도마다 새 토큰. 토큰을 가진 시도만 `complete`/`fail`. 가진 게 아니면 `fail`은 no-op, `complete`는 `TurnClaimLost`이며 아무것도 저장하지 않는다. 토큰은 서버 내부 값이고 외부 API·로그에 나타나지 않는다.
2. **NFR-R03 멱등성 표**: `PROCESSING`이면 거절(`TurnInProgress`, AI 실행 없음), `FAILED`면 같은 질문을 재사용해 재실행, `COMPLETED`면 재생.
3. **`persistence-design.md` §7**: Lease/만료와 요청 시점 stale 재청구는 "하나의 제안된 해법이지 승인된 의미가 아니다". 채택하려면 System-Architecture §33과 API 명세(외부에서 관찰되는 재시도 결과 포함)의 선행 변경·승인이 필요하다.
4. **상태기계는 이미 `FAILED → PROCESSING`(RESUMED)을 가진다.** 복구가 `PROCESSING`을 `FAILED`로 되돌리면 기존 재시도 경로가 그대로 쓰인다. 새 상태가 필요하지 않다.

---

# 5. 대안

각 대안은 *해결하는 문제 / 동작 / 장점·단점 / 정합성·영향*을 같은 틀로 적는다. 측정한 비용은 없다.

## R0 — 하지 않는다 (현 상태, 운영 활성화 금지 유지)
- 해결: 아무것도. 위험을 코드로 막아 둘 뿐이다(`Settings` 허용 목록).
- 장점: 정책 변경 없음. 단점: 운영이 영구 저장소를 못 쓴다 — M8의 목적(재시작을 넘는 영속성)이 운영에서는 달성되지 않는다.

## R1 — 운영자 수동 해제
- 동작: 명시적 관리 명령이 `PROCESSING`이고 일정 시간 지난(또는 지정한) turn을 `FAILED`로, `claim_token`을 `NULL`로 바꾼다.
- 장점: 자동 의미가 새로 생기지 않는다. 외부 계약 불변. 살아 있는 원래 시도가 있더라도 토큰이 없어졌으므로 `TurnClaimLost`로 안전하다(답 저장 없음).
- 단점: 사용자는 운영자가 개입할 때까지 `409`를 본다. "얼마나 지난 것을 해제할지"는 사람이 판단한다. 현재 `turns`에 시각 열이 없어 "오래됨"을 DB만으로는 알 수 없다(대화·메시지의 `created_at`으로 간접 추정 가능, 정확하지 않다).
- 정합성: 새 canonical 의미 없음. 수동 UPDATE는 ADR-016 §6.1이 이미 금지했으므로 **승인된 도구**로만 해야 한다.

## R2 — 시작 시 일괄 해제 (단일 인스턴스 보장 아래)
- 동작: 프로세스가 요청을 받기 **전에** 모든 `PROCESSING` turn을 `FAILED`·`claim_token=NULL`로 바꾼다. 이후 같은 `turn_id` 재시도는 `RESUMED`로 질문을 재사용해 AI를 다시 실행한다.
- 안전의 전제: "이 DB를 쓰는 다른 살아 있는 프로세스가 없다." 이 전제가 거짓이면 살아 있는 시도의 claim을 지우게 된다 — 그 시도는 `TurnClaimLost`로 답을 저장하지 못하므로 **이중 답변은 생기지 않지만** AI 실행이 낭비된다.
- 전제를 코드로 강제하는 방법(R2′): 시작 때 `pg_try_advisory_lock(<고정 키>)`를 풀 밖의 **전용 연결**에서 잡고 프로세스 수명 동안 유지한다. 못 잡으면 시작을 거절한다(fail closed). 프로세스가 죽으면 연결이 끊겨 락이 풀린다. 그러면 락을 잡은 프로세스가 곧 유일한 살아 있는 인스턴스이므로 모든 `PROCESSING`은 죽은 프로세스의 것이고 일괄 해제가 증명 가능하게 안전하다.
- **한계 (§2의 경우 2)**: 시작 시 일괄 해제는 재시작 *전*에만 일어난다. 프로세스가 사는 동안 저장소 장애로 생긴 `PROCESSING`은 다음 재시작까지 `409`로 남는다. R2′만으로는 이 트리거가 닫히지 않는다. 덮으려면 R2′에 더해 (a) 같은 프로세스가 자신의 진행 중 claim 토큰 집합을 알고 있다는 점을 이용한 주기적/해제 실패 시 청소(락 보유자만이 유일한 인스턴스이므로 토큰 집합 밖의 `PROCESSING`은 고아다 — **미설계 후보**), 또는 (b) R1(수동), 또는 (c) R3(lease)가 필요하다. 어느 쪽이든 §8의 새 항목 결정이 먼저다.
- 장점: 시간(TTL)이 없다 — "얼마가 지나야 stale인가"라는 측정 불가능한 값이 필요 없다. 스키마 변경 없음. 상태기계 변경 없음. 외부 계약에서 바뀌는 것은 "재시작 뒤 같은 `turn_id` 재시도가 `409` 대신 처리된다" 하나다.
- 단점: 단일 인스턴스 전제(현재 배포는 `--workers 1`, 단일 호스트). Phase 3 서비스 분리나 다중 worker가 되면 다시 결정해야 한다. 두 릴리스가 겹치는 배포(blue/green)는 시작이 거절된다. PgBouncer 트랜잭션 풀링과는 세션 advisory lock이 맞지 않는다(현재 사용하지 않음). 크래시와 재시작 사이의 시간(`RestartSec=15s` + 모델 로드)에는 어차피 서버가 없다.

## R3 — Lease(만료) + 요청 시점 stale 재청구
- 동작: `turns`에 `claim_expires_at`을 두고 claim 때 `now()+TTL`을 기록한다. `PROCESSING`이고 만료된 turn은 새 시도가 CAS(`status`·`claim_token` 조건)로 재청구하며 토큰을 교체한다. 원래 시도가 살아 있다면 `TurnClaimLost`.
- 장점: 인스턴스 수와 무관하다. 재시작 없이 복구된다.
- 단점: 마이그레이션(0002)과 `Turn`/`claim_turn` 시그니처 변경(시각 주입)이 필요하다 — 도메인 변경이다. **TTL 값에 근거가 없다**(§3의 120초+는 추정). TTL이 실제 실행보다 짧으면 정상 실행이 중복 실행된다(이중 답변은 토큰이 막지만 LLM 비용·지연이 이중). 시계 출처(DB `now()` vs 앱)를 정해야 한다. `TURN_IN_PROGRESS`가 시간 한정 의미로 바뀐다.
- 정합성: `persistence-design.md` §7이 이 대안을 "선행 승인 필요"로 명시한 바로 그것이다.

## R4 — Heartbeat lease
- R3 + 실행 중 주기적 갱신. 긴 실행도 짧은 TTL로 보호하지만 백그라운드 스레드·갱신 실패 처리 등 구성요소가 늘어난다. 현재 규모(단일 프로세스, 최대 약 2분 실행)에서는 R3보다도 근거가 약하다. 비교를 위해 적는다.

## 요약 비교

| | 외부 계약 변경 | 스키마 | 도메인 변경 | 새 측정 필요 | 인스턴스 수 의존 | 자동 복구 |
|---|---|---|---|---|---|---|
| R0 | 없음 | 없음 | 없음 | 없음 | — | 없음 |
| R1 | 없음 | 없음 | 없음 | (판단 기준) | 없음 | 없음(수동) |
| R2/R2′ | 재시작 뒤 재시도 결과 | 없음 | 없음 | 없음 | **단일 인스턴스** | 재시작 때 |
| R3 | `409` 지속 시간 | 0002 | `Turn`·`claim_turn` | **TTL 근거** | 없음 | 요청 시점 |
| R4 | R3 + | 0002 | R3 + | R3 + 갱신 주기 | 없음 | 요청 시점 |

## 권고 (결정은 승인자의 것) — **채택: R2′ + R1, §10.1**

**R2′(시작 시 해제 + advisory lock으로 단일 인스턴스 강제)를 1순위로, R1을 보조로 권한다 — 단, R2′는 §2의 경우 1(프로세스 사망)만 닫는다. 경우 2(생존 중 저장소 장애)는 R1 보조 또는 위 한계의 (a)가 있어야 닫힌다.** 이유: 현재 배포가 실제로 단일 인스턴스이고, 근거 없는 TTL 값을 정하지 않아도 되며, 도메인·스키마를 바꾸지 않고, 안전의 전제를 문서가 아니라 코드가 강제한다. 단점인 인스턴스 의존성은 Phase 3 서비스 분리의 재검토 트리거로 명시한다. R3는 다중 인스턴스가 현실이 되고 실행 시간 분포를 측정한 뒤의 후속 후보다.

이 권고를 승인해도 §7의 검증이 끝나기 전에는 운영 활성화(A-6)를 허용하지 않는다.

---

# 6. 승인되면 바뀌어야 하는 문서

권고(R2′)를 승인하는 경우의 목록이다. **M8-6에서 모두 반영했다(§10.7).** 초안 시점에는 아래를 하나도 바꾸지 않았다.

| 문서 | 필요한 변경 |
|---|---|
| System-Architecture §33 | "영구 PROCESSING turn은 남지 않는다"를 영속 저장소의 프로세스 사망 경우와 구분해 고친다. 시작 시 해제를 명시한다 |
| `api-specification.md` §4.3 / §4.3.1 | 재시작 뒤 같은 `turn_id` 재시도의 관찰 결과, §9 A11 갱신 |
| `persistence-design.md` §7, §15 | "Crash recovery semantics" 항목을 닫고 R2′를 승인된 요구로 옮긴다 |
| ADR-016 §8 A-4 | Open → 이 ADR로 닫음 |
| `docs/m2-service-baseline.md` §2.8.2 | 영속 저장소 절 추가 |
| `Settings.POSTGRES_ENVIRONMENTS` | 허용 환경 확대는 §7 검증 뒤 **코드 변경으로** 한다. 우회용 설정 키를 만들지 않는다 |

---

# 7. 승인 후 구현 시 필요한 검증 (R2′ 기준)

1. 시작 시 해제: SIGKILL된 프로세스가 남긴 `PROCESSING` turn이 새 프로세스 시작 뒤 `FAILED`가 되고, 같은 `turn_id` 재시도가 질문을 재사용해 `200`이 되며 USER 메시지가 중복되지 않는다(현재 갭 테스트의 `KNOWN GAP` 단언을 이 기대로 교체).
2. 두 번째 인스턴스: advisory lock을 못 잡으면 시작이 거절되고 **기존 인스턴스의 `PROCESSING`을 건드리지 않는다**.
3. 락 해제: 프로세스가 죽으면 락이 풀려 다음 인스턴스가 시작한다. 연결이 끊긴 채 살아 있는 프로세스(좀비)가 락을 쥔 경우의 동작을 정한다.
4. 해제와 동시 요청: 해제가 끝나기 전에는 요청을 받지 않는다(시작 순서).
5. 이중 실행 안전: 해제된 turn에 원래 시도가 살아 돌아와 `complete_turn`을 호출하면 `TurnClaimLost`이고 아무것도 저장되지 않는다(이미 있는 계약 테스트가 보장하는지 확인).
6. 로그: 해제된 turn 수와 `conversation_id`만 남기고 질문·claim token은 남기지 않는다.
7. 시작 순서가 `verify_schema_revision` 이후, 요청 수락 이전인지.
8. §2의 경우 2: 프로세스가 사는 동안 `complete_turn`·`fail_turn`이 실패해 생긴 `PROCESSING`이 승인된 방법으로 풀리고, 같은 `turn_id` 재시도가 `200`이 되는지(두 번째 갭 테스트의 `KNOWN GAP` 단언을 교체).

---

# 8. 결정이 필요했던 사항 (승인자에게) — 결과는 §10.1

1. **R0 / R1 / R2′ / R3 중 무엇으로 갈 것인가.** 위 권고는 R2′+R1이다.
2. 운영이 **단일 인스턴스(단일 worker, 단일 호스트)** 임을 Phase 2·3 초기까지 보장할 수 있는가. 못 한다면 R2′는 부적합하다.
3. 재시작 뒤 같은 `turn_id` 재시도가 `409`가 아니라 처리된다는 **외부 관찰 변화**를 승인하는가(API 명세 변경 포함).
4. 해제된 turn의 원래 시도가 죽었다고 가정할 때 낭비되는 LLM 실행(재시도 때 한 번 더)을 수용하는가.
5. (R3를 택할 경우) TTL의 근거가 될 실행 시간 분포 측정을 먼저 할 것인가.
6. 운영 활성화(A-6)를 이 ADR의 §7 검증 완료 뒤로 묶을 것인가.
7. **프로세스가 산 채로 저장소 장애를 겪은 turn(§2의 경우 2)을 어떻게 풀 것인가.** R2′는 재시작이 있어야 푼다. 재시작 없이 풀려면 R1 운영 절차, 생존 중 청소(미설계), R3 중 하나가 필요하다. 해제 실패를 `ChatUseCase`에서 한정 횟수 재시도하는 방안은 일시적 단절만 줄일 뿐 장애가 길면 같은 결과이므로 단독 해법이 아니다.

# 9. 알려지지 않은 것

- 프로세스 사망의 실제 빈도, 정당한 PROCESSING 시간의 실제 분포.
- SIGTERM에서 SIGKILL로 넘어가는 경우 진행 중 요청이 몇 개나 되는지.
- 생존 중 저장소 장애(단절, 풀·락·문장 타임아웃)가 claim과 완료 사이에서 실제로 얼마나 자주 일어나는지. 타임아웃 경로의 재현은 하지 않았다.
- 운영 PostgreSQL이 세션 advisory lock을 지원하는 연결 경로(풀러 없음)로 접근되는지 — 이 세션은 운영 서비스에 접속하지 않았다. **M8-6에서도 여전히 모른다**(§10.9). A-6의 확인 항목이다.

---

# 10. 결정 기록과 구현 (M8-6)

이 절은 §2–§9의 분석이 아니라 **승인된 결정과 구현 사실**이다. 확인한 것과 추정은 구분해 적는다.

## 10.1 승인 (2026-10-14)

| # | 승인 내용 | §8의 질문 |
|---|---|---|
| 1 | **R2′ + R1을 채택한다** | 1 |
| 2 | PostgreSQL Conversation 저장소당 **단일 활성 인스턴스**를 강제한다 | 2 |
| 3 | 시작 시 `PROCESSING → FAILED`를 자동 복구한다 | 1, 4 |
| 4 | 프로세스 생존 중 저장소 장애로 남은 turn은 R1 관리 명령으로 복구한다 | 7 |
| 5 | 이전 claim token으로는 완료·실패 상태 변경을 할 수 없다(기존 계약, 변경 없음) | — |
| 6 | 재시작 뒤 같은 `turn_id` 재시도의 동작 변경을 승인한다(`409` → 처리) | 3 |
| 7 | R3 Lease/TTL/Heartbeat는 이번 범위에서 제외한다 | 5 |
| 8 | 운영 활성화는 ADR-016 A-6의 별도 승인이 필요하다 | 6 |

단일 인스턴스(`--workers 1`, 단일 호스트)는 이 결정의 **전제**이고 코드가 강제한다(§10.2). Phase 3 서비스 분리나 다중 worker가 되면 이 ADR을 다시 연다. 이 구현은 다중 인스턴스 지원을 흉내 내지 않는다 — 두 번째 인스턴스는 기동에 실패한다.

## 10.2 R2′ — 단일 인스턴스 강제

구현: `postgres_instance_lock.py` (`InstanceLock`, `InstanceLockMonitor`).

- **락**: `pg_try_advisory_lock(0x4441534B, 0x434F4E56)` — ASCII "DASK"·"CONV"의 두 int32. 대기하지 않는다(두 번째 인스턴스는 큐에 서지 않고 기동을 멈춘다).
- **범위·충돌**: advisory lock은 **데이터베이스 단위**다. 다른 DB의 같은 키와 충돌하지 않는다. 락은 **협조적**이라, 같은 DB에서 같은 두 정수를 쓰는 다른 프로그램과는 충돌한다 — 알려진 것은 없고, 운영자 CLI(§10.5)가 의도적으로 같은 키를 쓴다. 키는 코드 상수이고 설정이 아니다.
- **전용 연결**: SQLAlchemy 풀 밖의 DBAPI 연결(autocommit)이다. 풀의 재활용·`pool_pre_ping`·재연결이 락을 새 세션으로 옮긴다고 가정하지 않는다 — 이 연결은 **재연결하지 않는다**. 죽으면 락은 사라진 것이고 모듈은 그렇게 취급한다. `application_name = dask-instance-lock`, keepalive·`tcp_user_timeout`·`statement_timeout`을 걸고, PostgreSQL 14+에서는 유휴 세션 타임아웃으로 세션(과 락)이 죽지 않게 `idle_session_timeout = 0`을 세션에 설정한다.
- **소유는 확인한다, 가정하지 않는다**: 락을 얻은 직후와 이후 매 점검에서 `pg_locks`에 **이 백엔드(`pid = pg_backend_pid()`)가 이 키를 가지고 있는지** 묻는다. `SELECT 1` 같은 생존 확인은 연결이 살아 있고 락이 없는 경우를 건강하다고 오판한다.
- **순서**(테스트로 고정): DB 표식(G1~G3) → 스키마 검증 → **락 획득 → 시작 시 복구 →** 모델 로드 → 요청 수락. 락을 얻기 전에는 DB의 어떤 turn도 바꾸지 않고, 락이 거절되면 모델을 로드하기 전에 멈춘다. uvicorn은 앱 팩토리가 반환한 뒤에야 소켓을 bind하므로 락 점유 중인 두 번째 인스턴스는 **한 번도 listen하지 않았다**(실제 uvicorn 프로세스로 확인).
- **종료**: `close`는 모니터 정지 → 풀 dispose → **락 해제를 마지막에** 한다. 풀이 남아 있는 동안 이 프로세스는 아직 쓸 수 있으므로 다른 인스턴스가 시작하면 안 된다. SIGKILL·OOM으로 죽으면 서버가 연결 종료를 감지해 락이 풀린다(로컬 루프백에서 즉시 풀렸다).
- **PgBouncer 트랜잭션 풀링은 지원하지 않는다.** 그 경우 락을 건 문장과 확인하는 문장이 서로 다른 서버 세션에서 실행될 수 있어 소유 확인이 실패하고 **기동이 거절된다** — 이것은 최선 노력의 *탐지*이지 호환성 주장이 아니다. 세션 풀링은 검증하지 않았으므로 역시 지원 대상이 아니다.
- **적용 범위**: 락은 *서비스*의 것이다. `PostgresConversationRepository`·Alembic·테스트 하네스는 락을 잡지 않는다. **M8-6 이전 빌드는 락을 잡지 않으므로** "락을 쥔 프로세스 = 유일한 인스턴스"는 M8-6 이후 빌드끼리만 성립한다 — A-6에서 롤링·blue/green 배포를 하지 않는다(겹치는 새 빌드는 기동이 거절된다).

## 10.3 R2′ — 시작 시 복구

구현: `postgres_recovery.recover_orphaned_turns`. 락을 쥔 직후, 요청 수락 전에 `build_conversation_store`가 호출한다.

- **한 트랜잭션**: 영향받는 conversation의 행 잠금을 `conversation_id` 순서로 먼저 잡고(어댑터의 잠금 규약), `status = 'PROCESSING'`인 turn만 `FAILED`·`claim_token = NULL`로 바꾼다. `lock_timeout`(기본 5s)이 대기를 제한한다. 어떤 오류든 전부 롤백되고 **기동 실패**다.
- **바꾸지 않는 것**: USER 메시지(보존), ASSISTANT 메시지(**임의 생성 없음**), COMPLETED·FAILED turn, 인용 스냅샷, 다른 turn. 새 테이블·열·마이그레이션·포트 메서드 없음.
- **멱등**: 두 번째 실행은 0건이다.
- **로그**: `recovered_turn_count`, `recovered_conversation_count`, conversation id(최대 50). 질문·답변·claim token·turn_id·URL은 남기지 않는다.
- **안전의 근거**: 락을 쥔 프로세스가 유일한 인스턴스이므로 모든 `PROCESSING`은 죽은 시도의 것이다. 이 전제가 어긋나도(§10.4의 감지 지연) 이중 답변은 생기지 않는다 — 복구된 turn에 되살아난 원래 시도가 `complete_turn`을 부르면 `TurnClaimLost`이고 아무것도 저장되지 않는다(테스트로 확인). 최악은 낭비된 AI 실행이다.

## 10.4 락 손실 — fail-closed와 그 한계

락을 쥔 연결이 끊기거나 소유를 증명할 수 없으면 **손실**이다. 재시도도 재연결도 없다(재연결은 새 세션이고, 이미 시작한 다른 인스턴스와 경합할 수 있다).

| 단계 | 동작 |
|---|---|
| 감지 | `InstanceLockMonitor`가 5초마다 소유를 확인한다. 점검이 오류·`lock_not_held`·5초 내 무응답(`check_timed_out`)이면 손실이다 |
| 1. 수락 중단 | `ServingGate`를 닫는다. 이후 **모든 라우트**(`/health` 포함)가 계약에 이미 있는 `INTERNAL_ERROR`(500)를 돌려준다. 새 상태 코드·에러 코드는 없다 |
| 2. 기존 요청 정리 | 이미 진행 중인 요청은 끝나도록 둔다(그 요청의 쓰기는 claim token이 보호한다). 마지막 요청이 끝나는 즉시, 늦어도 10초 뒤 |
| 3. 종료 | `os._exit(75)` — **0이 아닌** 종료 코드. 로그에 `CRITICAL`로 이유 분류·종료 코드만 남긴다 |

**systemd와의 관계 (확인된 사실, 임시 사용자 유닛으로 실측)**: `Restart=on-failure`는 종료 코드 75(`status=75/TEMPFAIL`)를 재시작하고, 종료 코드 0은 재시작하지 않는다. 실제 서버 프로세스를 같은 지시자(`Restart=on-failure`, `KillSignal=SIGTERM`)로 돌려 락 세션을 서버 쪽에서 끊었더니 `status=75/TEMPFAIL` → `Scheduled restart job` → 새 MainPID로 정상 복귀했다. SIGTERM(uvicorn 정상 종료)은 종료 코드 0으로 끝나 **재시작되지 않는다** — 그래서 락 손실은 uvicorn의 정상 종료를 요청하지 않고 스스로 0이 아닌 코드로 끝낸다. `deploy/systemd/dask.service.in`은 `SuccessExitStatus`·`RestartPreventExitStatus`·`RestartForceExitStatus`를 정의하지 않으므로 75의 의미를 바꾸는 것이 없다(테스트가 고정). 락이 점유된 두 번째 인스턴스는 `status=1/FAILURE`로 끝나 `RestartSec=15s`마다 다시 시도하고 한 번도 listen하지 않았다.

**감지의 한계 (확인 vs 추정)**
- *확인*: 서버가 백엔드를 끝내거나(`pg_terminate_backend`) 락이 세션에서 풀리면 다음 점검(≤ 간격 + 타임아웃)에 감지된다.
- *추정, 측정하지 않음*: 케이블 분리처럼 **조용히** 끊긴 연결(RST·FIN 없음)은 질의가 오류도 응답도 없이 멈춘다. 점검 타임아웃(5초)은 그 점검을 손실로 판정하지만, 서버 쪽 세션이 락을 *놓았는지*는 서버의 TCP 감지(서버 keepalive 설정)에 달려 있고 이 구현이 통제하지 못한다. 클라이언트 쪽은 keepalive 약 25초·`tcp_user_timeout` 20초로 소켓을 포기하게 했다.
- 그 창 안에서 이 프로세스는 계속 서비스할 수 있고, 다른 인스턴스가 시작해 이 인스턴스의 turn을 복구했을 수 있다. 결과는 낭비된 AI 실행이지 중복 답변이 아니다(§10.3).
- 서버 쪽 세션이 남아 락이 풀리지 않으면 재시작한 인스턴스는 락 거절로 반복 실패한다(안전한 방향의 실패). 얼마나 걸리는지는 측정하지 않았다.
- `/health`만 실패시키는 것으로 끝내지 않았다. 그러나 프로세스 *밖*의 감시자가 `/health`에서 500을 보고도 재시작하지 않는 배포라면 종료 코드 75가 재시작을 일으키는 유일한 경로다 — 현재 유닛은 그렇다.

## 10.5 R1 — 운영자 수동 복구

구현: `python -m dask.admin.recover_turn` (`src/dask/admin/recover_turn.py`, `postgres_recovery.release_stranded_turn`). HTTP 관리 API는 만들지 않았다.

```
python -m dask.admin.recover_turn --conversation-id C --turn-id T        # 조회 · dry-run (기본)
python -m dask.admin.recover_turn --conversation-id C --turn-id T \
    --execute --expect-claim-fingerprint FP                               # 변경 (서비스 정지 후)
```

- 설정은 서비스와 같은 `DASK_*`(`load_settings`)다. 그래서 운영 환경 거절, `dask.environment` 표식, 스키마 검증이 그대로 적용된다. DB URL은 인자로 받지 않는다(`ps`·셸 기록에 남는다).
- **dry-run은 아무것도 바꾸지 않고 락도 잡지 않는다.** 상태, claim 보유 여부, **claim 지문**(토큰 SHA-256의 앞 12자리 — 토큰이 아니다), USER·ASSISTANT 메시지 수, 락을 쥔 서버 PID를 보여 준다.
- `--execute`는 `--expect-claim-fingerprint`가 있어야 한다. 갱신 SQL이 지문을 **조건으로 반복**하므로 dry-run 이후 상태·claim이 바뀌었으면 아무것도 바꾸지 않는다(`CLAIM_CHANGED`). 한 행만 바꾼다.

**안전성의 근거와 증명하지 못한 부분 (구분해서 보고)**

| 경우 | 판정 |
|---|---|
| **서비스를 정지한 뒤** 실행 | **구현됨, 안전성 증명됨.** 도구가 서비스와 **같은 인스턴스 락을 직접 획득**한다. 락을 얻으면 살아 있는 D-ask 인스턴스가 없으므로 살아 있는 요청도 없고, 모든 PROCESSING은 죽은 시도의 것이다. 도구는 끝날 때까지 락을 쥐어 그 사이 서비스가 시작하지 못하게 한다 |
| **서비스를 켠 채**(재시작 없이) 실행 | **BLOCKED — 구현하지 않았다.** 별도 프로세스는 turn이 "stranded"인지 "느리다"인지 알 수 없다. AI 호출은 트랜잭션 사이에, DB 연결 없이 실행되므로 DB에는 그 신호가 없다. 증명하려면 락을 쥔 인스턴스와의 협조 채널이 필요하다 — 인증된 경로는 ADR-007 밖의 새 접근 모델이 필요하고 비인증 HTTP 관리 API는 금지다. **force 옵션도 없다.** 가동 중 인스턴스가 있으면 `--execute`는 거절된다(`REFUSED`, 종료 코드 4) |

운영 절차: ① `systemctl stop dask` ② dry-run ③ `--execute --expect-claim-fingerprint …` ④ `systemctl start dask`. ④의 시작 시 복구가 *남은 모든* 고아를 어차피 복구하므로, 이 도구가 의미 있는 경우는 정확히 한 turn만 풀고 나머지를 그대로 두고 싶을 때(조사 목적)다. 그렇지 않다면 재시작만으로 충분하고 더 단순하다.

감사 기록은 stderr의 구조화 로그 한 줄이다: conversation id, turn id, OS 사용자, 모드, 결과(`DRY_RUN`·`RELEASED`·`REFUSED`·`NOTHING_TO_RECOVER`·`CLAIM_CHANGED`·`ERROR`). 질문·답변·claim token·URL·비밀번호는 출력과 로그 어디에도 없다(테스트가 센티널 값으로 확인).

종료 코드: 0 완료(또는 대상을 찾은 dry-run), 1 설정·DB 오류, 2 사용법, 3 복구할 것 없음(없거나 PROCESSING이 아님), 4 거절(락 점유·지문 누락·지문 불일치).

## 10.6 외부에서 관찰되는 변화 — 하나

| | PostgreSQL 저장소, 재시작 전 | 재시작 뒤 |
|---|---|---|
| 같은 `turn_id` + 같은 query | `409 TURN_IN_PROGRESS`가 계속 | **FAILED로 복구되어 질문을 재사용해 처리된다(200)**, USER 메시지는 중복되지 않는다 |
| 같은 `turn_id` + 다른 query | `409 TURN_ID_CONFLICT` | 변화 없음(복구된 FAILED turn도 같은 질문만 받는다) |

InMemory 저장소의 동작은 달라지지 않았다. 새 HTTP 상태 코드·에러 코드·응답 필드는 없다. 락 손실 중 요청 거절은 기존 `INTERNAL_ERROR`(500)다. 프로세스가 **산 채로** 저장소 장애를 겪은 turn은 재시작 또는 R1 전까지 계속 `409 TURN_IN_PROGRESS`다(§10.9).

## 10.7 이 결정으로 바뀐 문서·코드

`System-Architecture.md` §33, `api-specification.md` §4.3.1·A11, `persistence-design.md` §7·§15, `m2-service-baseline.md` §2.8.2·§2.8 인수 기록, ADR-016(상태·A-4·§9.3·§10.3), 이 ADR. 코드: `postgres_instance_lock.py`, `postgres_recovery.py`, `composition_root/serving_gate.py`, `api/serving.py`, `admin/recover_turn.py`, `wiring.build_conversation_store`, `api/app.py`, `Settings`의 거절 문구(허용 목록 자체는 그대로). `ConversationRepositoryPort`, 도메인, Alembic 0001, `ChatUseCase`는 바꾸지 않았다.

## 10.8 검증 기록 (§7의 항목 대응)

모든 검증은 일회용 PostgreSQL 14.24 클러스터(`127.0.0.1:54392`, `dask_test`, 임시 디렉터리)에서만 했다. 운영 5433과 Docker 5432에는 접속하지 않았다.

| §7 항목 | 증거 |
|---|---|
| 1 시작 시 해제 | `test_postgres_crash_recovery.py::test_a_killed_server_is_recovered_…` — 실제 SIGKILL 뒤 새 프로세스가 요청 수락 전에 FAILED·claim NULL로 만들고, 같은 `turn_id` 재시도가 200, USER 1개 |
| 2 두 번째 인스턴스 | 같은 파일의 실제 uvicorn 두 프로세스(거절·비정상 종료·listen 없음·기존 turn 불변)와 `test_postgres_instance_lock.py`의 진행 중 요청 중 두 번째 인스턴스 거절(같은 claim, 이후 첫 요청 200·COMPLETED) |
| 3 락 해제 | 락 소유 프로세스 SIGKILL → 다음 인스턴스 기동·고아 복구. SIGTERM → 락 해제. 연결이 끊긴 채 사는 프로세스는 §10.4(감지 후 종료) |
| 4 해제 전 요청 금지 | 기동 순서 테스트(표식 → 스키마 → 락 → 복구 → 스택), 팩토리 반환 전에는 listen하지 않음 |
| 5 이중 실행 안전 | 복구된 turn에 이전 토큰으로 `complete_turn`은 `TurnClaimLost`·저장 없음, 이전 토큰의 `fail_turn`은 새 claim을 지우지 않음 |
| 6 로그 | 복구 로그·CLI 출력·감사 기록에 센티널 질문·토큰·비밀번호 없음 |
| 7 시작 순서 | 표식 없는 DB·미지원 스키마 revision은 잠기지도 복구되지도 않음 |
| 8 경우 2 | 승인된 방법은 재시작 또는 R1. 산 프로세스는 자동으로 풀리지 않음을 **한계로 고정**(`test_a_database_fault_in_a_live_process_still_strands_…`), 재시작 뒤 같은 `turn_id` 200, R1 뒤 같은 `turn_id` 200 |

테스트: 신규 65개(`test_postgres_instance_lock.py` 36, `test_admin_recover_turn.py` 22, `test_postgres_crash_recovery.py` 7). 전체 `tests_app`는 3421 passed · 64 skipped · **10 failed**이며, 실패 10건은 변경 전 main과 **같은 10건**이다(`test_document_api.py` multipart 8, `test_hybrid_runtime.py` 1, `test_openai_adapter.py` 1). 안전장치 15곳을 하나씩 일부러 부수고(락 미획득, 복구 생략, 상태 조건 제거, 지문 조건 제거, 락 증명 생략, 게이트 미설치, 종료 코드 0, 소유 확인 항상 참 등) 테스트가 모두 잡는지 확인했다.

## 10.9 알려지지 않은 것과 남은 한계

- 조용한 단절의 감지·서버 쪽 락 해제 시간(§10.4) — 추정, 측정하지 않았다.
- 산 프로세스가 저장소 장애로 만든 stranded turn은 **재시작 또는 R1 전까지 자동으로 풀리지 않는다.** 서비스를 켠 채 푸는 방법은 BLOCKED다(§10.5). 발생 빈도는 여전히 측정하지 않았다.
- 운영 PostgreSQL이 세션 advisory lock을 지원하는 **직접 연결 경로**로 접근되는지 — 운영 서비스에 접속하지 않았다.
- 서버 쪽 `tcp_keepalives_*`·`idle_session_timeout` 운영 설정 — 확인하지 않았다.
- `os._exit(75)`는 정상 종료 절차(lifespan shutdown)를 건너뛴다. 프로세스가 끝나면 연결과 락은 OS와 서버가 정리하며, 쓰기 중이던 트랜잭션은 롤백된다(claim token이 보호).
- 소켓이 조용히 죽은 채 점검이 정지해 있으면 정상 종료의 `lock.release()`가 그 점검(`tcp_user_timeout` ≈ 20초, 추정)이 끝나기를 기다릴 수 있다. 그 상황은 이미 손실로 판정되어 프로세스가 10초 유예 뒤 종료하는 경로이므로 영향은 종료 지연에 한정된다(`TimeoutStopSec=120s` 이내).
- 락 손실 후 유예 시간(10초)과 점검 간격(5초)은 **측정하지 않은 잠정값**이다. 설정이 아니라 `wiring.py`의 상수다.

## 10.10 운영 활성화 — 허가되지 않았다

`Settings.POSTGRES_ENVIRONMENTS = ("local", "test")`는 그대로이고(*M8-6 시점. 2026-10-23부터 production 포함, ADR-016 §12*), `DASK_ENVIRONMENT` 명시 요구와 DB 표식도 그대로다. 이 ADR의 Accepted는 ADR-016 A-6을 승인하지 않는다. A-6에서 추가로 필요한 것: 운영 런북(§10.5의 절차 포함), DB 계정·권한 보호, 풀러 금지와 직접 연결 확인, 롤링·blue/green 배포 금지, 서버 keepalive·`idle_session_timeout` 확인, 운영 DB에서의 세션 advisory lock 동작 확인. 허용 목록을 넓히는 것은 설정이 아니라 **A-6 승인과 함께하는 코드 변경**이다. *(M8-6 시점의 문장. 2026-10-23 이후 코드 변경은 준비됐고, 병합 시점과 승인의 관계는 ADR-016 §12.4의 규칙을 따른다 — 병합은 승인이 아니다.)*
