# ADR-017 — Conversation Turn Crash Recovery

# 1. Status

```
Decision status: Proposed (2026-10-14). 초안이다. 검토·승인 전이다. Accepted가 아니다.
Implementation status: 없음. 이 ADR은 어떤 코드·스키마도 바꾸지 않았다.
                       현재 동작의 재현 테스트와 운영 활성화 차단만 있다(§3, §7).
```

- 범위: 영속 저장소에서 **프로세스가 claim을 쥔 채 죽었을 때** `PROCESSING` turn을 어떻게 다룰지.
- ADR-016 §8의 **A-4**를 닫는 후보 문서다. A-4는 이 ADR이 승인될 때까지 Open이다.
- 이 ADR은 다음을 바꾸지 않는다: `ConversationRepositoryPort`, `Conversation`의 상태 전이, claim token 계약, NFR-R03 멱등성 표, API 명세. 승인되면 어느 canonical 문서를 어떻게 바꿔야 하는지는 §6에 있다.
- **승인되지 않은 TTL, claim 탈취, 자동 재할당은 구현하지 않았다.** `persistence-design.md` §7이 "승인 전에는 어댑터가 만료를 만들거나 다른 시도가 유효한 canonical claim을 재청구하게 하면 안 된다"고 못 박는다.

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

# 3. 재현 (확인된 사실)

`tests_app/test_postgres_crash_recovery_gap.py` — 실제 자식 프로세스가 실제 앱(`create_openai_app`, PostgreSQL 저장소)을 띄우고 첫 LLM 호출에서 스스로 `SIGKILL`한다. 일회용 클러스터(`127.0.0.1:54392`, `dask_test`)에서만 실행했다.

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

운영 활성화는 이 상태가 풀릴 때까지 `Settings`가 막는다(`POSTGRES_ENVIRONMENTS = ("local", "test")`, `test_conversation_store_config.py`).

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

## 권고 (결정은 승인자의 것)

**R2′(시작 시 해제 + advisory lock으로 단일 인스턴스 강제)를 1순위로, R1을 보조로 권한다 — 단, R2′는 §2의 경우 1(프로세스 사망)만 닫는다. 경우 2(생존 중 저장소 장애)는 R1 보조 또는 위 한계의 (a)가 있어야 닫힌다.** 이유: 현재 배포가 실제로 단일 인스턴스이고, 근거 없는 TTL 값을 정하지 않아도 되며, 도메인·스키마를 바꾸지 않고, 안전의 전제를 문서가 아니라 코드가 강제한다. 단점인 인스턴스 의존성은 Phase 3 서비스 분리의 재검토 트리거로 명시한다. R3는 다중 인스턴스가 현실이 되고 실행 시간 분포를 측정한 뒤의 후속 후보다.

이 권고를 승인해도 §7의 검증이 끝나기 전에는 운영 활성화(A-6)를 허용하지 않는다.

---

# 6. 승인되면 바뀌어야 하는 문서

권고(R2′)를 승인하는 경우. 이 ADR은 아래를 하나도 바꾸지 않았다.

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

# 8. 결정이 필요한 사항 (승인자에게)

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
- 운영 PostgreSQL이 세션 advisory lock을 지원하는 연결 경로(풀러 없음)로 접근되는지 — 이 세션은 운영 서비스에 접속하지 않았다.
