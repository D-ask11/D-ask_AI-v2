# D-ask v2 Phase 1 — External API Specification

```
Status: DECIDED (M2-5, API Layer)
```

작성일: 2026-09-23
갱신일: 2026-09-24 (Conversation 목록 / 삭제 §4.6 / §4.7)
갱신일: 2026-09-29 (FE 정렬 — Message 목록 §4.8, Conversation title §4.9, Citation v1.1 `excerpt` §6.4, citation 순서 §6.1, consumer error 의미 §7.2. 결정 기록: `docs/proposals/api-contract-fe-alignment.md`)
갱신일: 2026-09-29 (NFR-R03 — Chat `turn_id` §4.3.1, `TURN_IN_PROGRESS` / `TURN_ID_CONFLICT` §7.2)
갱신일: 2026-10-04 (ADR-007 — ADMIN_ONLY bearer failure semantics §7.2)
갱신일: 2026-10-04 (ADR-008 — public rate limit과 upload-size failure semantics §7.2)
갱신일: 2026-10-14 (ADR-017 — 영속 저장소에서 재시작 뒤 같은 turn_id 재시도의 관찰 결과 §4.3.1, A11. 새 status code · error code 없음)
갱신일: 2026-10-20 (구조화 조회 MEAL 데이터 계약 §5.4.1 — `kind: MEAL`의 status · query · data 형상, 예시 파일 묶음과 Backend·Frontend 계약 테스트. 새 status code · error code 없음)
갱신일: 2026-11-06 (구조화 조회 SCHEDULE 데이터 계약 §5.4.2 — `kind: SCHEDULE`의 status · query · data 형상, 예시 파일 묶음과 Backend 계약 테스트. NEIS 등록 정보를 그대로 전달하며 공식 PDF와 대조하지 않는다. 새 status code · error code 없음)
갱신일: 2026-11-11 (시간표 질문 고정 안내문 §5.4.3 — 수업 시간표는 조회하지 않고, 시간표 조회 질문은 검색 대신 기존 `INSUFFICIENT_EVIDENCE`의 고정 안내문으로 답한다. 새 `result_type` · `kind` · status code · error code · 필드 없음)
갱신일: 2026-11-16 (구조화 조회 TIMETABLE 데이터 계약 §5.4.4 — `kind: TIMETABLE`의 status · query · data 형상, 예시 파일 묶음과 Backend 계약 테스트. 기본 꺼짐이며 기능 플래그와 공식 시간표 검증 기록이 모두 있을 때만 생산한다. 기능이 꺼진 배포의 동작(§5.4.3)은 그대로다. 새 status code · error code 없음)
갱신일: 2026-10-19 (구조화 조회 R1 — `result_type` `STRUCTURED_ANSWER`와 `structured` §5.4, Message 목록 §4.8. 읽기·직렬화 계약만 정의하며 이 문서는 아직 어떤 질문도 구조화 조회로 연결하지 않는다. 설계: `docs/design/structured-lookup-response-contract.md`. 새 status code · error code 없음)

---

# 1. 이 문서의 범위

이 문서는 **Client ↔ Backend external API contract**를 소유한다.

Phase 1에서 외부 caller가 D-ask에 접근하는 유일한 경로이며, 여기에 적힌 것이 곧 공개 계약이다.

## 1.1 이 문서가 소유하는 것

```
Client ↔ Backend transport (protocol / 직렬화 / version prefix / streaming 여부)
endpoint 목록과 HTTP method
request / response DTO 필드 집합
external Citation schema
external error envelope, Phase 1 error code enum, HTTP status mapping
X-Owner-Id 의미와 취급
operational endpoint(`/health`)가 version prefix 밖에 있는 이유
```

## 1.2 이 문서가 소유하지 않는 것 (참조만 한다)

```
Failure taxonomy (Domain Result / Request Error / System Failure)   System-Architecture §31
Failure attribution                                                 System-Architecture §32
Internal Citation (evidence_id)                                     System-Architecture §25
AssistantResult의 생성 / 보존 / 표현 책임 분리                        System-Architecture §6 / §26 / §33
API Response Mapper 경계 원칙, evidence_id 비노출 원칙               System-Architecture §26
Observability projection                                            System-Architecture §27
GROUNDED_ANSWER 최소 citation cardinality                            System-Architecture §30
STRUCTURED_ANSWER의 AssistantResult 규칙(sources 없음, structured 필수)  System-Architecture §6
Message Persistence Rule                                            System-Architecture §33
Conversation ownership의 신뢰 수준                                   FR-C02 / NFR-S02
corpus source_type enum (TXT 포함, 업로드 허용 형식과 다르다)             corpus-manifest-spec.md
Request ID 생성·전파 방식                                            NFR-O01
application이 현재 무엇을 baseline으로 쓰는지                         docs/m2-service-baseline.md
CORS 허용 origin과 정책 값 (배포 설정)                                 docs/m2-service-baseline.md §2.14
```

canonical owner가 있는 정의를 이 문서에서 다시 쓰지 않는다.

---

# 2. Transport

```
protocol      REST over HTTP
직렬화         request: application/json
              예외 — POST /api/v1/documents는 multipart/form-data (§3.3, §4.4)
              response: 항상 application/json
version prefix /api/v1
streaming     Phase 1은 non-streaming
```

## 2.1 이 결정이 선점하지 않는 것

System-Architecture §3 / §39 / §42가 "Phase 1에서 REST/gRPC/WebSocket을 비교하지 않는다"고 말하는 대상은 **Backend ↔ AI 통신 프로토콜**이다. Phase 1은 Modular Monolith이므로 Backend와 AI 사이에는 네트워크 경계가 존재하지 않으며, 그 비교는 서비스 분리가 실제로 발생하는 Phase 3으로 이관되어 있다.

이 문서의 결정은 **Client ↔ Backend** 경계에만 적용된다. 두 경계는 서로 다른 결정이며, §42의 `Backend ↔ AI Network Protocol`은 여전히 Open Decision이다.

## 2.2 Streaming

PRD §5.1은 실시간 Streaming의 지원 방식과 프로토콜을 후속 기술 설계로 미룬다. 따라서 Phase 1 응답은 하나의 완결된 JSON 문서이며, SSE / WebSocket / chunked streaming 중 어느 것도 이 문서가 선택하지 않는다.

## 2.3 Browser cross-origin 접근 (CORS)

CORS 허용 여부와 허용 origin은 **배포(runtime) 설정이며 이 계약의 일부가 아니다.** 설정 방법, 미설정 시 동작(CORS 비활성, same-origin만 가능), 정책 값은 `docs/m2-service-baseline.md` §2.14가 소유한다. CORS를 켜도 endpoint, DTO, header 의미, error code는 바뀌지 않는다. 계약이 보장하는 것은 다음 두 가지다.

- 허용된 origin의 브라우저 client는 §3.1 `X-Owner-Id`와 §3.3 `Content-Type`을 보낼 수 있고, §3.2 `X-Request-ID`를 읽을 수 있다.
- credential(cookie)을 쓰는 cross-origin 요청은 지원하지 않는다.

**§2 "response는 항상 application/json"의 명시적 예외.** CORS preflight(`OPTIONS` + `Access-Control-Request-Method`)는 application API endpoint가 아니라 브라우저의 CORS 프로토콜 교환이다. 허용된 preflight의 200 응답과 거부된 preflight(허용되지 않은 origin / method / header)의 400 응답은 CORS middleware가 만들며, 둘 다 `text/plain`이고 거부 응답은 §7 error envelope가 아니다. client는 preflight 응답 body를 해석하지 않는다 — 브라우저가 처리하고 page에는 network 오류로만 보인다. 두 응답 모두 §3.2 `X-Request-ID`는 가진다.

---

# 3. 공통 규약

## 3.1 `X-Owner-Id` (요청 header, 필수)

```
X-Owner-Id: owner_123
```

```
필수 여부   Conversation / Chat endpoint(§4.1–§4.3, §4.6–§4.8)에서 필수
            Document endpoint(§4.4, §4.5)는 사용하지 않는다
성격        caller가 제공하는 anonymous ownership partition key
            Backend는 값을 발급하지 않고, 형식을 해석하지 않고, 같은지만 비교한다
아닌 것     authentication credential이 아니다
            authorization의 근거가 아니다
            verified identity가 아니다
용도        Conversation ownership isolation
```

**권장 client 정책 (계약 요구가 아니라 권장).** 브라우저 client는 최초 방문 시 `crypto.randomUUID()`로 값을 만들어 localStorage에 보관하고, Conversation / Chat 요청마다 보낸다. 형식 제약은 두지 않는다 — 누락 / 빈 값만 거부한다(아래).

이 정책의 결과를 감추지 않고 적는다. 값을 아는 누구나 그 partition의 Conversation을 읽고 삭제할 수 있으므로 값은 URL이나 로그에 싣지 않는다. 브라우저 저장소를 지우거나 다른 브라우저 · 기기에서 접속하면 이전 Conversation에 접근할 수 없으며 복구 경로는 없다. 다른 브라우저에서 연 Conversation은 `CONVERSATION_FORBIDDEN`(403)이다.

Phase 1은 authentication을 구현하지 않는다(PRD, FR-C02 Phase 1 제약, NFR-S02). 따라서 `X-Owner-Id`의 위·변조 방지는 Phase 1 Acceptance Criteria가 아니며, 이 header는 **완전한 보안 경계가 아니다.**

NFR-S02가 요구하는 것은 "요청의 사용자 식별 정보와 Conversation의 `owner_id`가 일치하지 않는 경우 접근을 거부할 수 있어야 한다"이며, §4의 `CONVERSATION_FORBIDDEN`이 이를 충족한다.

**기록해 두는 결과 (Phase 1 accepted risk):** owner가 다른 요청에 404가 아니라 403을 돌려주므로, 소유자가 아닌 caller도 해당 `conversation_id`가 존재한다는 사실을 알 수 있다. 이는 NFR-S02가 Phase 1 ownership을 논리적 격리로 한정했기 때문에 허용되는 것이며, 인증이 도입되는 후속 Phase에서 재검토 대상이다(§10 A1).

적용 범위는 `conversation_id`를 path 또는 body로 받는 모든 Conversation endpoint — 조회(§4.2), Chat(§4.3), 삭제(§4.7), Message 목록(§4.8) — 다. 목록(§4.6)은 요청한 owner의 Conversation만 돌려주므로 다른 owner의 Conversation 존재를 드러내지 않는다.

403과 404를 같은 응답으로 합치지 않는 이유: 두 code는 caller에게 다른 행동을 요구하며(§7.2), Phase 1의 `X-Owner-Id`는 검증된 identity가 아니므로 404로 합쳐도 실제 보안 경계가 생기지 않는다 — 임의의 caller가 다른 owner의 header 값을 그대로 보낼 수 있다. 존재 여부 은닉은 identity가 검증되는 시점(인증 도입, A1)에 함께 결정한다.

header가 누락되거나 비어 있으면 `INVALID_REQUEST`(400)다.

Document는 사용자별 소유 자원이 아니라 D-ask의 **공용 Knowledge Base 자원**이다. 따라서 Document endpoint에는 ownership 개념이 없고 `X-Owner-Id`를 받지 않는다. Document endpoint는 Knowledge Base를 관리하는 내부/관리용 API이며, Phase 1은 관리자 인증도 구현하지 않는다. **공개 배포 시에는 별도 보호가 필요하다**(§10 A7). 첫 Public Student Pilot의 normative access 분류와 release gate는 `docs/adr/ADR-005-public-pilot-access-boundary.md`가 소유한다.

## 3.2 `X-Request-ID` (응답 header)

모든 응답에 서버가 생성한 상관관계 식별자가 실린다(NFR-O01). inbound `X-Request-ID`는 신뢰하지 않으며 id로 채택하지 않는다. 같은 값이 error envelope의 `request_id`로도 실린다.

## 3.3 Content-Type

request body가 있는 endpoint는 `application/json`을 요구한다. 예외는 Document 등록(`POST /api/v1/documents`) 하나이며, 파일 업로드를 위해 `multipart/form-data`를 사용한다(§4.4). 응답은 항상 `application/json`이다.

---

# 4. Endpoints

Phase 1 `/api/v1`에는 아래 8개만 존재한다.

```
POST   /api/v1/conversations
GET    /api/v1/conversations
GET    /api/v1/conversations/{conversation_id}
GET    /api/v1/conversations/{conversation_id}/messages
DELETE /api/v1/conversations/{conversation_id}
POST   /api/v1/chat
POST   /api/v1/documents
GET    /api/v1/documents/{document_id}
```

Document 목록 / 삭제 / 수정, pagination은 **Phase 1에 없다.** 없는 것은 미구현이 아니라 계약상 부재다.

Conversation 목록 / 삭제(§4.6 / §4.7)는 2026-09-24 M2 Conversation 완성 작업에서 추가되었다. 새 path를 만들지 않고 기존 Conversation resource path에 method를 더했으며, 새 error code도 만들지 않았다.

Message 목록(§4.8)과 Conversation title(§4.9)은 2026-09-29 FE 정렬 작업에서 추가되었다. 새 error code는 없다.

## 4.1 Conversation 생성

```
POST /api/v1/conversations
X-Owner-Id: owner_123
```

request body 없음.

성공 — `201 Created`

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "created_at": "2026-09-23T04:12:31.884210+00:00",
  "title": null
}
```

```
conversation_id   서버가 생성한다. caller가 지정할 수 없다 (NFR-S01)
created_at        RFC 3339 / ISO 8601, offset 포함. 서버는 UTC(`+00:00`)로 낸다
title             string | null. §4.9. 생성 직후에는 질문이 없으므로 null
owner_id          저장되지만 응답에 노출하지 않는다
```

caller가 body로 `conversation_id`를 보내더라도 무시한다.

## 4.2 Conversation 조회

```
GET /api/v1/conversations/{conversation_id}
X-Owner-Id: owner_123
```

성공 — `200 OK`

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "created_at": "2026-09-23T04:12:31.884210+00:00",
  "title": "생활관 귀사 시간이 언제야?"
}
```

규칙

```
conversation이 존재하지 않음        CONVERSATION_NOT_FOUND (404)
X-Owner-Id가 소유자와 불일치        CONVERSATION_FORBIDDEN (403)
```

Message 목록은 이 endpoint의 범위가 아니다(§4.8). 응답은 conversation 자체의 식별 정보와 title만 담는다.

## 4.3 Chat

```
POST /api/v1/chat
Content-Type: application/json
X-Owner-Id: owner_123
```

request

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "turn_id": "0b8f7c2e-6d1a-4c3e-9f4b-2a7d5e8c1b90",
  "query": "생활관 귀사 시간이 언제야?"
}
```

```
conversation_id  필수. 비어 있지 않은 문자열
turn_id          필수. 비어 있지 않은 문자열, 최대 128자. 이 논리 요청의 식별자 — §4.3.1
query            필수. 비어 있지 않은 문자열, 최대 1000 code points
그 밖의 필드       거부한다 (INVALID_REQUEST)
```

**`query` 길이 상한 (2026-10-01).** 단위는 Unicode code point이며, `turn_id`·excerpt 상한과 같다. UTF-16 unit, UTF-8 byte, 모델 token이 아니다. 1000을 넘는 `query`는 400 `INVALID_REQUEST`다(§7.4). request 검증 단계에서 거부하므로 conversation 확인, User Message 저장, retrieval, generation 중 어느 것도 실행되지 않는다(NFR-S01). retrieval mode(DENSE / HYBRID / HYBRID_RERANK)와 무관하게 같은 계약이다.

이 값은 모델과 독립된 외부 계약이며, 특정 모델의 입력 한도에서 나온 것이 아니다. 근거: 현재 Golden v1 최장 query가 92 code points라 충분한 여유가 있고, 일반 문자로 된 1000 code points 이하 query는 Phase 2 reranker의 pair 한도 안에 든다(m2-service-baseline §2.15). 상한 안의 query라도 모델 내부 한도를 넘는 극단적 입력(NFKC가 크게 늘리는 호환 문자)은 그 adapter가 별도로 거부하며, 그것은 이 계약의 일부가 아니다. 실제 사용 데이터가 생기면 재검토한다(§10 A13).

**저장할 수 없는 문자 (2026-10-14, ADR-016).** `X-Owner-Id`, `conversation_id`(path·body), `turn_id`, `query`에 NUL(U+0000) 또는 lone surrogate(U+D800–U+DFFF)가 있으면 400 `INVALID_REQUEST`다. 저장소 기술과 무관하게 같은 계약이며(PostgreSQL은 이 문자를 저장할 수 없다), 요청 검증 단계에서 거부하므로 어떤 것도 저장되지 않는다. 값은 응답에 나오지 않는다. 이는 `X-Owner-Id` 형식 검증(§9 "후속")이 아니다.

`top_k`는 request 파라미터가 아니다. service `top_k`는 application 설정이 소유하며(F-006 Open Decision, m2-service-baseline §3), 외부 caller가 retrieval 폭을 지정하지 않는다.

처리 순서

```
1. conversation 존재 여부 확인
2. X-Owner-Id와 conversation owner 확인
3. turn claim (§4.3.1)             ← 새 turn이면 User Message 저장, 완료된 turn이면 6으로
4. Message 저장과 AI 실행          ← System-Architecture §33이 소유
5. 결과를 external API response로 mapping
6. response 반환
```

**3번의 내부 순서는 이 문서가 소유하지 않는다.** User/Assistant Message의 저장 시점과 실패 의미는 **System-Architecture §33 Message Persistence Rule**이 소유한다(Invariant 21 / 22). 여기에 옮겨 적지 않는다 — 규칙을 두 곳에 두면 한쪽이 조용히 낡는다.

3번에는 사용자에게 반환할 결과의 결정이 포함된다. Application이 AI 실행 결과로부터 `AssistantResult`(결과 유형과 사용자에게 보일 출처)를 만들고, 그것을 Assistant Message와 **하나의 저장**으로 남긴다(System-Architecture §26 / §33). 4번 mapping은 그 저장된 값을 외부 표현으로 옮길 뿐이며, §4.8 Message 목록도 같은 값을 같은 방식으로 옮긴다.

이 문서가 기술하는 것은 caller가 관측하는 결과다.

```
GROUNDED_ANSWER          200
INSUFFICIENT_EVIDENCE    200   (오류가 아니다. §5.2)
완료된 turn의 재전송       200   최초 응답과 같은 본문 (§4.3.1)
처리 중인 turn의 재전송    409   TURN_IN_PROGRESS
다른 질문에 쓰인 turn_id   409   TURN_ID_CONFLICT
AI 실행 System Failure    500   INTERNAL_ERROR
월간 LLM 예산 차단        503   BUDGET_BLOCKED   (§7.2. 모델 호출이 필요한 경우만. 근거 부족 응답 · 완료된 turn의 재전송은 해당하지 않는다)
```

세 경우의 대화 기록이 각각 어떻게 남는지는 §33을 본다.

**5번 mapping은 4번의 전제 조건이 아니다.** §33의 sequence는 Assistant Message 저장을 `App-->>API: APIResponse`보다 앞에 두며, 저장 조건은 정상 `AIExecutionResult`의 존재다. mapping은 그 뒤에 오는 transport 단계다.

이 순서를 뒤집을 수도 없다. mapping은 API Layer의 책임이고(§26), Application이 "mapping이 성공했는가"를 알아야 저장할 수 있다면 §20의 의존 방향이 뒤집히며, §33의 규칙이 transport로 새어 나가 두 번째 transport가 그것을 다시 구현해야 한다.

**외부 표시 결정은 저장 전에 일어난다.** 결과를 사용자에게 줄 수 없는 경우 — 외부 표현이 미결정인 location(§6.2), 또는 §6.4 상한을 넘는 evidence — `AssistantResult`를 만드는 단계에서 거부된다. caller는 `INTERNAL_ERROR`(500)를 받고, Assistant Message는 저장되지 않는다. Conversation에는 질문만 남으며, 이는 다른 AI 실행 실패와 같은 상태다(§33). mapping 단계에는 실패할 결정이 남아 있지 않다. 현재 두 경로 모두 도달 불가능하다 — parser는 미결정 location type을 만들지 않고, C0 chunk는 상한을 넘지 않는다(§6.4).

1·2번이 실패하면 Message는 저장되지 않고 AI pipeline도 실행되지 않는다. 3번이 `TURN_IN_PROGRESS` / `TURN_ID_CONFLICT`로 거부되어도 마찬가지다.

### 4.3.1 Logical turn과 재전송 (NFR-R03)

Chat 요청 하나는 **logical turn** 하나다. 같은 turn을 다시 보내도 질문, 답변, AI 실행이 중복되지 않는다.

**`turn_id`의 의미.**

```
식별 대상     한 conversation 안의 논리 요청 하나 (질문 하나와 그 답)
생성 책임     client. 새 질문을 보낼 때마다 새 값을 만든다. UUID를 권장한다(형식은 강제하지 않는다)
유일성        conversation 범위. 다른 conversation의 같은 turn_id는 서로 무관하다
query 결합    turn_id는 처음 함께 보낸 query에 영구히 묶인다. 비교는 문자열 완전 일치다
              (공백 정규화 없음)
재전송        같은 요청을 다시 보낼 때 — timeout, 연결 끊김, INTERNAL_ERROR · BUDGET_BLOCKED 이후 — 같은 turn_id와
              같은 query를 그대로 보낸다
새 turn_id    재전송이 아니라 새 turn이다. 같은 query여도 질문과 답이 하나씩 더 생긴다
아닌 것       X-Request-ID가 아니다. X-Request-ID는 시도(attempt)마다 서버가 새로 만드는 추적 id이며
              turn을 식별하지 않는다(§3.2)
```

**상태와 재전송 결과.** 서버는 `(conversation_id, turn_id)`마다 turn 상태를 기록한다.

```
turn 상태     같은 turn_id + 같은 query를 받으면
──────────   ─────────────────────────────────────────────────────────────────────
없음          User Message를 저장하고 PROCESSING으로 claim한 뒤 AI를 실행한다
PROCESSING   AI를 실행하지 않는다. 409 TURN_IN_PROGRESS — 나중에 같은 turn_id로 다시 보낸다
FAILED       새 User Message를 만들지 않고 처음 저장한 질문을 재사용한다.
             PROCESSING으로 다시 claim한 뒤 AI를 다시 실행한다
COMPLETED    AI를 실행하지 않고 아무것도 저장하지 않는다.
             저장된 답변과 AssistantResult로 최초와 같은 200 응답을 돌려준다

같은 turn_id + 다른 query → 상태와 무관하게 409 TURN_ID_CONFLICT. 저장도 실행도 없다
```

- **FAILED**는 claim 이후 답을 저장하지 못한 turn이다 — AI 실행 System Failure, `AssistantResult`를 만들 수 없는 결과(§4.3 위) 등. 질문은 남는다(System-Architecture §33).
- **응답 유실.** 서버는 완료했지만 client가 응답을 받지 못한 경우, 같은 turn_id로 다시 보내면 COMPLETED 재전송이다. 새 질문, 새 답변, AI 재실행은 없다.
- **replay 응답은 최초 응답과 같다.** 둘 다 저장된 `AssistantResult`를 같은 mapping으로 표현한다(§6.5). §4.8 Message 목록의 같은 답변과도 같다.
- **동시성.** 같은 turn_id의 요청이 동시에 도착해도 AI는 최대 한 번 실행된다. claim(상태 확인 · 질문 저장 · PROCESSING 전이)과 완료(답변 저장 · COMPLETED 전이)가 각각 하나의 원자적 단계이기 때문이다. 먼저 claim한 요청만 실행하고, 나머지는 `TURN_IN_PROGRESS`다. FAILED turn의 동시 재시도도 하나만 claim한다.
- **실패한 turn과 Context.** 답이 없는 turn은 completed exchange가 아니므로 이후 질문의 Context에 들어가지 않는다. 재시도가 성공하면 그 질문과 답은 처음 질문한 위치의 exchange가 된다. 재시도의 Context는 처음 질문한 위치 이전의 exchange에서 고른다.
- **삭제.** Conversation을 삭제하면 turn 기록도 함께 사라진다. 이후 같은 turn_id는 `CONVERSATION_NOT_FOUND`이며 replay되지 않는다.
- **보장 범위.** turn 기록은 Conversation과 같은 저장소에 있다. 기본 저장소는 process memory이므로(m2-service-baseline §2.8) **이 보장은 서버 process가 살아 있는 동안만** 성립한다. 재시작 후에는 conversation 자체가 없으므로 같은 turn_id는 `CONVERSATION_NOT_FOUND`다 — 중복 생성은 일어나지 않지만 replay도 되지 않는다.
- **영속 저장소에서의 재시작 (ADR-016 · ADR-017; 운영 활성화 전에는 개발·테스트 환경에서만 선택된다).** PostgreSQL 저장소를 쓰면 conversation과 turn이 재시작을 넘어 남고, replay도 재시작을 넘는다. 서버가 claim한 turn을 처리하다가 죽으면 그 turn은 PROCESSING으로 남지만, **다음 서버는 요청을 받기 전에 그런 turn을 FAILED로 되돌린다**. 그래서 같은 turn_id + 같은 query의 재시도는 `TURN_IN_PROGRESS`가 아니라 FAILED의 재시도로 처리된다 — 저장된 질문을 재사용하고 AI를 다시 실행하며 User Message는 늘지 않는다. 같은 turn_id + 다른 query는 여전히 `TURN_ID_CONFLICT`다. 서버가 **살아 있는 채로** 저장소 장애를 겪어 claim이 남은 turn은 서버가 다시 시작되거나 운영자가 풀기 전까지 `TURN_IN_PROGRESS`일 수 있다 — 이때도 다른 turn과 conversation은 영향받지 않고 새 turn_id는 정상이다.
- **노출하지 않는 것.** turn 상태와 turn_id는 §4.8 Message 목록에 나타나지 않는다. 답이 없는 질문이 FAILED인지 PROCESSING인지는 외부에서 구분되지 않는다(§9).

## 4.4 Document 등록

```
POST /api/v1/documents
Content-Type: multipart/form-data
```

`X-Owner-Id`를 사용하지 않는다(§3.1).

request (multipart field)

```
file    필수. 업로드할 원본 문서 파일
title   필수. 문서 표시 제목. 공백만으로 이루어진 값은 invalid
```

지원 형식

```
PDF
HWP
```

HWPX, HTML, DOCX, TXT 및 그 밖의 형식은 `UNSUPPORTED_MEDIA_TYPE`(415)으로 거부한다. HWPX와 TXT는 corpus 부트스트랩으로만 들어오는 형식이다(corpus 멤버십·parser 지원과 업로드 허용은 별개다. [ADR-012](../adr/ADR-012-hwpx-parser.md), [ADR-013](../adr/ADR-013-txt-source-type-and-parser.md)). 형식은 **파일 bytes로 판정한다.** 파일 확장자나 part의 Content-Type은 caller가 보낸 값이므로 판정 근거가 아니다.

등록 규칙

```
document_id    서버가 UUID 기반으로 생성한다 (`doc_` + UUID hex). caller가 지정할 수 없다
source_name    업로드된 원본 파일명. client가 보낸 directory 경로 부분은 제외한다
source_type    서버가 bytes에서 검증한 형식. caller가 지정할 수 없다
content hash   파일 bytes의 SHA-256. 중복 판정에만 쓰며 응답에 노출하지 않는다
```

중복 기준은 **파일 내용 hash**다. 파일명·`title`·경로는 중복 기준이 아니다. 같은 content hash의 문서가 이미 등록되어 있으면 `DOCUMENT_ALREADY_EXISTS`(409)다. 서버 기동 시 적재된 corpus 문서도 등록된 문서이므로 중복 판정 대상이다.

Phase 1은 애플리케이션 수준의 별도 파일 크기 제한을 두지 않는다.

처리 — **동기식**

```
Upload → Validation → Parsing → Chunking → Embedding → Index → 201 Created
```

`201 Created`는 파일을 수신했다는 뜻이 아니라, 문서가 Knowledge Base에 등록되어 **즉시 Retrieval 대상**이라는 뜻이다. async job, queue, background task는 없다.

**All-or-nothing.** Parsing / Chunking / Embedding / Indexing 중 하나라도 실패하면 등록 전체가 실패하며 `INTERNAL_ERROR`(500)다. 실패한 문서는 §4.5에서 조회되지 않고 Retrieval 대상으로 남지 않는다. 같은 파일은 원인이 해결된 뒤 다시 등록할 수 있다(409가 아니다).

성공 — `201 Created`

```json
{
  "document_id": "doc_3f9c2a7e5b1d4e8fa6c0b9d2e7f41a53",
  "title": "2026학년도 학사일정",
  "source_name": "2026학년도_학사일정.pdf",
  "source_type": "PDF"
}
```

동기 indexing이므로 `status` 필드는 없다.

오류

```
file / title 누락, 빈 title, 빈 파일        INVALID_REQUEST (400)
동일 content hash 문서가 이미 등록됨          DOCUMENT_ALREADY_EXISTS (409)
지원하지 않는 문서 형식                      UNSUPPORTED_MEDIA_TYPE (415)
parsing / indexing 등 내부 처리 실패         INTERNAL_ERROR (500)
```

## 4.5 Document 조회

```
GET /api/v1/documents/{document_id}
```

`X-Owner-Id`를 사용하지 않는다(§3.1).

성공 — `200 OK`. 응답 본문은 §4.4의 성공 응답과 같은 네 필드다.

```json
{
  "document_id": "doc_3f9c2a7e5b1d4e8fa6c0b9d2e7f41a53",
  "title": "2026학년도 학사일정",
  "source_name": "2026학년도_학사일정.pdf",
  "source_type": "PDF"
}
```

서버 기동 시 corpus manifest에서 적재된 문서는 manifest의 `document_id`로 조회된다.

노출하지 않는 것 — `DocumentResponse` 타입에 애초에 존재하지 않는다(§6.3과 같은 원칙).

```
content hash
chunk 목록 / chunk_id
embedding
retrieval score
원문 전체
index 내부 상태
```

오류

```
document_id가 등록된 문서가 아님   DOCUMENT_NOT_FOUND (404)
```

## 4.6 Conversation 목록

```
GET /api/v1/conversations
X-Owner-Id: owner_123
```

성공 — `200 OK`

```json
{
  "conversations": [
    {
      "conversation_id": "conv_9a1e4c7b2d5f4e0a8c3b6d1f9e2a7c4b",
      "created_at": "2026-09-24T02:10:05.120334+00:00",
      "title": "생활관 귀사 시간이 언제야?"
    },
    {
      "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
      "created_at": "2026-09-23T04:12:31.884210+00:00",
      "title": null
    }
  ]
}
```

규칙

```
범위       X-Owner-Id와 owner_id가 일치하는 Conversation만 (FR-C02)
           다른 owner의 Conversation은 존재 여부도 드러나지 않는다
항목       §4.2 응답과 같은 세 필드. owner_id / Message는 포함하지 않는다
순서       created_at 내림차순(최신 먼저), 같은 시각이면 conversation_id 오름차순
빈 결과    {"conversations": []} — 오류가 아니다
pagination 없음 (§9). 응답을 배열이 아니라 객체로 감싼 것은 이후 pagination 필드를
           추가해도 최상위 타입이 바뀌지 않게 하기 위해서다
최근 활동 순 정렬 / updated_at  없음 (§9)
```

오류

```
X-Owner-Id 누락 / 빈 값     INVALID_REQUEST (400)
```

## 4.7 Conversation 삭제

```
DELETE /api/v1/conversations/{conversation_id}
X-Owner-Id: owner_123
```

성공 — `204 No Content`, 응답 본문 없음.

규칙

```
삭제 범위    Conversation과 그 Message 전부(각 Assistant Message의 AssistantResult 포함),
             그리고 그 conversation의 turn 기록(§4.3.1).
             영구 삭제이며 복구 API는 없다. soft delete는 없다
삭제 이후    조회(§4.2) / Chat(§4.3) / Message 목록(§4.8) / 재삭제는 CONVERSATION_NOT_FOUND (404)
             목록(§4.6)에 나타나지 않는다
             이후 어떤 후속 질문의 Context에도 사용되지 않는다
진행 중 Chat  아래 "Chat과의 경합" 참조
```

**Chat과의 경합.** Chat(§4.3)과 삭제는 서로에 대해 원자적인 두 시점으로 순서가 정해진다.

```
Chat의 완료 시점   Assistant Message 저장과 turn COMPLETED 전이 — 하나의 원자적 단계
                   (System-Architecture §33의 저장 단계)
삭제 시점          Conversation과 Message 전체의 제거
```

두 시점 중 먼저 일어난 쪽이 결과를 정한다.

```
삭제가 먼저   Chat은 CONVERSATION_NOT_FOUND (404). 답변을 반환하지 않고,
             어떤 Message도 삭제된 Conversation에 저장되지 않는다
             (User Message 저장 전의 삭제도 같다)
Chat이 먼저   Chat은 이미 완료되었으므로 정상 응답(200)을 받는다.
             이어지는 삭제는 그 Assistant Message까지 함께 제거한다
```

"삭제된 Conversation에 대한 답변을 반환하지 않는다"는 이 순서에서의 의미다 — Chat의 완료 시점에 Conversation이 이미 삭제되어 있었다면 답변은 반환되지 않는다. 완료 시점 이후의 삭제는 이미 완료된 요청을 취소하지 않는다. 삭제는 진행 중인 Chat을 기다리지 않으며, 동시에 들어온 두 삭제 중 정확히 하나만 204를 받는다.

"이미 삭제됨"을 별도 상태로 구분하지 않는다. 영구 삭제된 Conversation은 존재한 적이 없는 Conversation과 관측상 같으며, 둘을 구분하려면 삭제 기록(tombstone)을 남겨야 하는데 그것은 이 계약이 요구하지 않는 저장 모델 결정이다.

오류

```
conversation이 존재하지 않음 (삭제된 경우 포함)   CONVERSATION_NOT_FOUND (404)
X-Owner-Id가 소유자와 불일치                      CONVERSATION_FORBIDDEN (403)
                                                  — Conversation은 삭제되지 않는다
X-Owner-Id 누락 / 빈 값                           INVALID_REQUEST (400)
```

## 4.8 Message 목록

```
GET /api/v1/conversations/{conversation_id}/messages
X-Owner-Id: owner_123
```

성공 — `200 OK`

```json
{
  "messages": [
    {
      "message_id": "msg_a1…",
      "role": "USER",
      "content": "생활관 귀사 시간이 언제야?",
      "created_at": "2026-09-29T01:00:01.000000+00:00",
      "reply_to": null,
      "result_type": null,
      "citations": null
    },
    {
      "message_id": "msg_b2…",
      "role": "ASSISTANT",
      "content": "생활관 귀사 시간은 …",
      "created_at": "2026-09-29T01:00:04.000000+00:00",
      "reply_to": "msg_a1…",
      "result_type": "GROUNDED_ANSWER",
      "citations": [ { "…": "§6.1 CitationResponse" } ]
    }
  ]
}
```

규칙

```
ownership      §4.2와 같다. 존재 확인 → owner 확인 순서도 같다
순서           저장 순서(System-Architecture §6). created_at 순서가 아니다
role           USER | ASSISTANT
USER           reply_to / result_type / citations = null (해당 없음을 뜻한다)
ASSISTANT      reply_to 필수 — 이 답변이 답한 USER message_id
               result_type 필수 — §5.3
               citations — GROUNDED_ANSWER ≥ 1, INSUFFICIENT_EVIDENCE = [],
                           STRUCTURED_ANSWER = [] (§5)
               structured — STRUCTURED_ANSWER에만 있다. 다른 result_type의 message에는
                           이 key 자체가 없다 (§5.4)
               Chat 응답(§4.3)으로 반환되었을 때와 같은 값, 같은 순서다 (§6.5)
짝 맺기         reply_to로 한다. 동시에 진행된 두 turn은 U1, U2, A2, A1처럼 저장될 수 있으므로
               인접한 message끼리 짝짓지 않는다
답 없는 USER    AI 실행이 실패했거나(§33) 아직 처리 중인 질문이다. 둘은 구분되지 않는다.
               실패한 질문은 같은 turn_id로 재시도하면 같은 message로 답을 얻는다(§4.3.1)
빈 결과         {"messages": []} — 오류가 아니다
pagination     없음 (§9)
노출 안 함       owner_id, 저장 순번(sequence), evidence_id, Conversation Context 선택 결과
```

오류

```
conversation이 존재하지 않음 (삭제된 경우 포함)   CONVERSATION_NOT_FOUND (404)
X-Owner-Id가 소유자와 불일치                      CONVERSATION_FORBIDDEN (403)
X-Owner-Id 누락 / 빈 값                           INVALID_REQUEST (400)
```

## 4.9 Conversation title

§4.1 / §4.2 / §4.6의 `title`.

```
title   string | null
        Conversation의 첫 USER Message(저장 순서 기준)의 content에서
        1. 연속된 Unicode 공백을 공백 1개로 접는다
        2. 앞뒤 공백을 제거한다
        3. 앞에서부터 최대 40 code point
        USER Message가 없으면 null
```

- **Backend가 소유하는 결정적 파생값이다.** 저장하지 않고 조회할 때 Conversation에서 파생한다. 모델 호출은 없다.
- Message는 수정되지 않고 삭제는 Conversation 단위이므로, 첫 질문이 저장된 뒤에는 title이 바뀌지 않는다.
- AI 실행이 실패한 첫 turn도 User Message는 저장되므로(§33) title이 생긴다.
- 40 code point는 title 자체의 정의이며, 어떤 consumer가 읽든 같은 값이다. 좁은 화면에서 더 줄여 보여주는 것은 client의 표시 문제다.
- 사용자 지정 title, 모델 생성 title은 없다(§9).

---

# 5. Chat Response

## 5.1 `GROUNDED_ANSWER`

`200 OK`

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "생활관 귀사 시간은 ...",
  "result_type": "GROUNDED_ANSWER",
  "citations": [
    {
      "title": "2026학년도 연간 학사일정 안내",
      "source_name": "2026-academic-calendar.pdf",
      "source_type": "PDF",
      "source_uri": "https://...",
      "location": {
        "type": "page",
        "page": 2
      },
      "excerpt": "생활관 귀사 시간 일요일 21:00까지 귀사하며, 지연 시 사전에 담당 교사에게 연락한다. …"
    }
  ]
}
```

(`…`는 예시 생략 표시이며 서버가 붙이는 문자가 아니다. excerpt는 인용된 evidence 전체다 — §6.4.)

Invariant

```
GROUNDED_ANSWER  →  citations 개수 >= 1
```

이 cardinality의 canonical owner는 **System-Architecture §30**이다. 외부 응답에서 관측되는 것은 그 도메인 규칙의 결과이며, API layer가 별도로 만들어내는 규칙이 아니다.

## 5.2 `INSUFFICIENT_EVIDENCE`

이것은 오류가 아니라 **정상 domain result**다(§31, Invariant 18).

`200 OK`

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "제공된 학교 문서에서 이 질문에 답할 근거를 찾지 못했습니다.",
  "result_type": "INSUFFICIENT_EVIDENCE",
  "citations": []
}
```

Invariant

```
INSUFFICIENT_EVIDENCE  →  citations 개수 = 0
```

**이 결과를 404 / 422 / 500 등 HTTP error로 변환하지 않는다.** 반대로 System Failure를 `INSUFFICIENT_EVIDENCE`로 변환하는 것도 금지된다(§31 Architecture Rule, Invariant 19). 두 방향 모두 금지이며, 그것이 §31이 error taxonomy를 architecture boundary라고 부르는 이유다.

## 5.3 필드

```
conversation_id  string   답변이 속한 conversation
answer           string   답변 본문
result_type      string   GROUNDED_ANSWER | INSUFFICIENT_EVIDENCE | STRUCTURED_ANSWER
citations        array    §6. GROUNDED_ANSWER는 1개 이상, INSUFFICIENT_EVIDENCE와 STRUCTURED_ANSWER는 0개
structured       object   §5.4. STRUCTURED_ANSWER에만 있다. 다른 유형의 응답에는 이 key가 없다
```

`answer`는 plain text다. citation marker(`[1]` 등)를 포함한다는 보장이 없으며, client는 answer에서 marker를 파싱하지 않는다. answer와 citation은 **답변 단위로** 연결된다(F-008). inline citation marker는 이 계약에 없다(§9, §10 A8).

`result_type`은 내부 도메인의 `ResponseResult.response_type`과 **이름이 다르다.** §26은 내부 정규화 모델과 외부 표시용 모델을 분리하며, 이름이 갈리는 지점이 바로 API Response Mapper가 존재하는 이유다. 내부 이름을 외부로 흘리지 않고, 외부 이름 때문에 내부를 고치지도 않는다.

`conversation_id`는 Application이 저장소에서 확인한 값이며 caller가 보낸 값을 그대로 되돌려주는 것이 아니다. 여러 턴을 동시에 보낸 caller가 요청 순서에 의존하지 않고 답변을 귀속시킬 수 있게 한다.

## 5.4 `STRUCTURED_ANSWER`

**문서를 검색해서가 아니라 구조화된 데이터를 조회해서** 만든 답변이다(예: 학교 공공 API의 급식·학사일정). 정상 domain result이며 `200 OK`다. AI의 `ResponseResult`가 아니다(System-Architecture §6, §30).

> 이 절은 `STRUCTURED_ANSWER`의 저장·복원·직렬화 계약을 정의한다. **생산하는 쪽은 급식 질문(§5.4.1)과 학사일정 질문(§5.4.2)뿐이다**: 기능 플래그가 켜진 배포에서, 규칙 기반 라우터가 확실하다고 판단한 질문(오늘 · 내일 · 날짜 · 이번 주)만 NEIS 캐시로 답한다. 그 밖의 질문은 지금까지와 똑같이 검색 경로로 간다. 다만 급식 질문임이 분명하지만 읽지 못하는 형태(어제 · 다음 주 · 요일 등)는 검색 대신 고정 안내문으로 답한다(§5.4.1 "질문 연결"). 학사일정(`SCHEDULE`)은 같은 방식으로 NEIS 캐시로 답한다(§5.4.2) — NEIS 등록 정보를 그대로 전달하며 공식 PDF와 대조하지 않는다. 수업 시간표(`TIMETABLE`, §5.4.4)는 **기본적으로 조회하지 않는다**: 시간표를 보여 달라는 질문은 검색 대신 고정 안내문으로 답하며, 그 응답은 `STRUCTURED_ANSWER`가 아니라 기존 `INSUFFICIENT_EVIDENCE`다(§5.4.3). 시간표 조회는 기능 플래그와 공식 시간표 검증 기록이 **둘 다** 있는 배포에서만 `STRUCTURED_ANSWER`를 만든다(§5.4.4).

`200 OK` (형식 예시 — 값은 실제와 다를 수 있다)

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "오늘(2026-10-19 월) 급식입니다. …\n출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 2026-10-19 15:00 (KST)",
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
    "as_of": "2026-10-19T06:00:00Z",
    "freshness": "FRESH",
    "query": { "from": "2026-10-19", "to": "2026-10-19", "meal_type": null },
    "data": { "meals": [ { "…": "§5.4.1 MEAL payload" } ] }
  }
}
```

Invariant

```
STRUCTURED_ANSWER  →  citations = []  이고  structured가 있다
다른 result_type   →  structured key가 없다 (null도 아니다)
```

필드 — `structured`

```
schema_version  integer         1 이상. structured 객체 형식의 버전
kind            string          무엇을 조회한 답인가. 정의된 값: `MEAL`(§5.4.1), `SCHEDULE`(§5.4.2), `TIMETABLE`(§5.4.4)
status          string          조회 결과의 상태. kind별로 §5.4.1이 정한다. 소스가 정상 응답한 결과만 표현한다 — 아래
source          object          출처. citation이 아니다
 ├─ kind          string        출처의 종류(예: NEIS_OPENAPI). corpus source_type과 별개 값이다
 ├─ name          string        사람이 읽을 출처 이름
 ├─ organization  string | null 출처가 설명하는 기관. 의미가 없으면 null
 └─ cross_check   object        다른 출처와 대조한 기록. 대조하지 않았으면 key가 없다
as_of           string          근거 데이터를 마지막으로 성공적으로 수집한 시각 — 답변 시각이 아니다.
                                RFC 3339, `created_at`과 같은 형식과 offset
freshness       string          근거 데이터가 얼마나 최신인가
query           object          질문이 해석된 조회 조건
data            object          조회 결과 payload. 형상은 kind별 계약의 소유다
```

규칙

```
출처는 citation이 아니다   문서가 아닌 출처를 CitationResponse로 표현하지 않는다(§6).
                        source_type enum(corpus-manifest-spec 소유)을 넓히지 않는다
출처·시각의 이중 표기       answer 본문은 출처와 마지막 확인 시각을 평문 한 줄로도 포함한다.
                        structured를 모르는 client도 출처를 볼 수 있게 하기 위함이다.
                        structured가 정본이고 본문 줄은 같은 값에서 함께 만든다
JSON 객체의 key 순서       의미가 없다. 서버는 query·data의 key를 정렬해서 낸다
크기                     query와 data를 합쳐 UTF-8 128 KiB 이하. 넘으면 저장하지 않고 거부한다 — 자르지 않는다
상태의 범위               status는 소스가 정상 응답한 결과(데이터 있음 / 없음 / 아직 게시되지 않음 /
                        범위 밖)만 표현한다. 소스 장애와 낡아서 거절한 캐시는 status가 아니라
                        System Failure다(INTERNAL_ERROR, §7). STRUCTURED_ANSWER나
                        INSUFFICIENT_EVIDENCE로 바꾸지 않는다(System-Architecture §31)
```

History(§4.8)와 live 응답은 같은 값을 같은 mapping으로 표현하며(§6.5), 같은 `turn_id`의 재전송(§4.3.1)은 저장된 `STRUCTURED_ANSWER`를 그대로 재생한다 — 다시 조회하지 않는다.

**Client의 책임 — 알 수 없는 `result_type`.** 새 `result_type` 값은 호환되는 추가다. client는 알 수 없는 값을 오류로 취급하지 않고 `answer`를 일반 답변으로 표시하며, `citations`가 비어 있으면 인용 영역을 생략하고, 알 수 없는 key는 무시한다. `STRUCTURED_ANSWER`의 출처는 위 규칙의 본문 줄만으로도 사용자에게 도달한다.

### 5.4.1 `kind: "MEAL"` — 급식 (`schema_version` 1)

`kind`가 `MEAL`인 `structured`의 정본 계약이다. 급식 `structured`는 아래 값만 가지며, **이 절에 없는 key를 만들어 내지 않는다**(producer의 whitelist). 모르는 key는 client가 무시한다(§5.4 Client의 책임).

**정본과 검증.** 예시 JSON은 `docs/product/contracts/structured-meal-v1/`의 파일이고 이 절의 예시는 그 파일과 **바이트 단위로 같다**. Backend 계약 테스트(`tests_app/test_structured_meal_contract.py`)는 ① 실제 급식 조회 경로(NEIS 행 → 스냅샷 → `MealLookup`)의 결과를 이 계약으로 투영해 파일과 비교하고, ② 이 절의 규칙을 독립적으로 구현한 검사기로 파일을 검증하고, ③ 이 절의 예시가 파일과 같은지 확인한다. Frontend 계약 테스트(`D-ask_Web-v2` `src/mappers/structured.contract.test.tsx`)는 같은 파일의 사본을 실제 파서와 화면으로 읽는다. 두 저장소는 파일 묶음의 SHA-256을 각자 고정한다:

```
contract bundle sha256   a0910168dd28703a1ce14ca3deb02939a014d1a049b04b74a74d250131730a4c
                         (파일을 이름 순으로, 각각 `이름 NUL 내용 NUL`을 이어 해시한다)
```

예시를 바꾸면 양쪽 테스트가 실패하며, 두 저장소를 함께 갱신해야 한다.

**변환 계층.** 급식 조회 결과(`dask.structured_lookup`의 `MealRecord` · `DayLookup`)를 이 계약으로 바꾸는 일은 **Application 계층**이 한 번 한다. `structured_lookup`은 Conversation을 몰라야 하고(System-Architecture §6), API mapper는 새 의미를 더하지 않으며(§26), 프런트엔드는 계약 밖의 값을 해석하지 않는다. `MealRecord`의 `dish_text_raw` · `nutrition` · `origins` · `neis_loaded_on` · record 단위 `source`는 v1 계약에 **싣지 않는다**(추가될 때는 선택 key로 더한다).

#### 공통 필드

```
schema_version  1                          정수. 호환되는 key 추가는 올리지 않고, 의미를 바꾸거나 필수 key를 더하면 올린다
kind            "MEAL"
source.kind     "NEIS_OPENAPI"
source.name     "NEIS 교육정보 개방 포털 급식식단정보"
source.organization  string | null         급식을 제공하는 학교의 이름(예: "대덕소프트웨어마이스터고등학교"). 설정에서 오며 알 수 없으면 null
as_of           UTC instant, `Z`로 끝남      캐시의 마지막 **성공** 수집 시각(마지막 시도·변경 시각이 아니다).
                                           producer가 UTC로 정규화한다. 초 이하 자리는 있어도 없어도 된다
freshness       "FRESH" | "STALE_WARNING"  STALE_WARNING = 마지막 성공 수집이 오래되었다(기본 48시간 초과, 설정 가능).
                                           한도(기본 7일)를 넘어 거절된 캐시와 캐시 없음은 응답이 아니라 System Failure다(INTERNAL_ERROR)
```

#### `query` — 질문이 해석된 조회 조건

```
from       YYYY-MM-DD   조회 시작일(포함)
to         YYYY-MM-DD   조회 종료일(포함). 하루 조회는 from = to
meal_type  "조식" | "중식" | "석식" | null   끼니를 지정하지 않았으면 null
세 key 모두 필수. from <= to 이고 범위는 31일 이하다
```

날짜는 시간대가 없는 달력 날짜(한국 학교의 날짜)다. "오늘·내일·이번 주"를 날짜로 바꾸는 규칙(KST, 주 = 월~일)은 질문 해석의 몫이며 이 계약은 해석된 결과만 싣는다.

#### `status`와 `data`

| `status` | 뜻 | `data` (필수 key) | 선택 key |
|---|---|---|---|
| `OK` | 범위 안에 급식이 하나 이상 있다 | `meals` (1개 이상) | `missing_days` |
| `NO_DATA` | NEIS가 이 날짜 **이후까지** 게시했는데 이 날짜에는 없다(주말·휴일·방학 등) | `published_through` (날짜) | `missing_days` |
| `NOT_YET_PUBLISHED` | 이 날짜가 NEIS가 게시한 마지막 날짜보다 뒤다 — **알 수 없다** | `published_through` (날짜 \| null) | `missing_days` |
| `OUT_OF_WINDOW` | 캐시한 학년도 범위 밖이다 | `window` = `{ "from", "to" }` (날짜) | `missing_days` |

- `NO_DATA`와 `NOT_YET_PUBLISHED`는 다른 사실이다: 전자는 "없다", 후자는 "아직 모른다". 섞지 않는다. `published_through`는 캐시에 급식이 하나도 없으면 `null`일 수 있고(`NOT_YET_PUBLISHED`만), `NO_DATA`에서는 항상 날짜다.
- **범위 조회**에서 급식이 없는 날은 `data.missing_days`에 `{ "date", "status" }`로 적는다(날짜 오름차순, 중복 없음, `status`는 `NO_DATA` · `NOT_YET_PUBLISHED` · `OUT_OF_WINDOW`). 범위의 모든 날은 `meals` 또는 `missing_days`에 나타난다. 하루 조회에서는 `missing_days`를 쓰지 않고, 범위 조회에서 빠진 날이 없으면 key를 생략한다.
- **급식이 전혀 없는 범위**의 `status`는 빠진 날의 상태 중 `NOT_YET_PUBLISHED` > `OUT_OF_WINDOW` > `NO_DATA` 순으로 우선한다(모른다는 사실이 "없다"보다 우선한다). 이 경우 `missing_days`는 필수다.
- 급식이 없는 상태에서는 `meals` key가 없다. `OK`가 아닌데 급식을 지어내거나, 빠진 날에 이전 날짜의 메뉴를 채우지 않는다.

#### `data.meals[]` — 필드 타입과 누락 처리

```
date       string  YYYY-MM-DD, 실제 존재하는 달력 날짜. 필수. query.from..to 안
meal_type  string  "조식" | "중식" | "석식". 필수. NEIS가 준 끼니만 싣는다 — 제공하지 않은 끼니는 항목 자체가 없다
dishes     array   1개 이상 100개 이하. 필수. NEIS가 준 순서 그대로
 ├─ name       string   필수. 공백만이 아니고 500 code point 이하. NEIS 메뉴 문구에서 맨 끝의 알레르기 묶음 `(1.2.5)`만 떼어 낸 것이다.
 │                      이름에 들어 있는 다른 괄호는 그대로 둔다(`땡초주먹밥(셀프)`)
 └─ allergens  array    필수. 정수 1 이상 99 이하. NEIS가 준 번호와 순서 그대로, 정렬·중복 제거·번역을 하지 않는다.
                        없으면 빈 배열 — null이 아니고 key를 생략하지도 않는다
calories   string | null  필수. NEIS `CAL_INFO`를 그대로(예: "1167.9 Kcal"). 숫자로 바꾸지 않는다.
                          NEIS가 주지 않았으면 null — 0이나 추정값을 쓰지 않는다
```

- 정렬: `meals`는 날짜 오름차순, 같은 날은 조식 → 중식 → 석식. (날짜, 끼니) 쌍은 한 번만 나온다. `query.meal_type`이 있으면 모든 항목이 그 끼니다.
- 이 계약의 값에 **소수(float)는 없다**: 숫자는 `allergens`의 정수와 `schema_version`뿐이고 열량은 문자열이다.
- 한도(계약): `meals` 500개 이하, 한 끼의 `dishes` 100개 이하, 범위 31일 이하, 모든 문자열 500 code point 이하이며 NUL이 없다. 한도를 넘는 값은 producer가 **자르거나 일부만 싣지 않고** 응답을 만들지 않는다(System Failure). Consumer는 한도를 넘거나 형상이 틀린 `data`를 통째로 해석하지 않고 `answer` 본문으로 돌아간다 — 일부 메뉴만 보여 빠진 것을 "없는 것"으로 오해하게 하지 않기 위함이다.
- 알레르기 번호의 뜻(1 난류, 2 우유 …)은 NEIS의 표기이며 이 계약이 해석하거나 번역하지 않는다. 사용자에게는 NEIS 원본 번호를 그대로 보여 주고 "정확한 정보는 학교 공지를 확인"하라고 안내한다.

#### 예시

`OK` — 하루 (조식·중식·석식):

<!-- contract-example: meal-ok-day -->
```json
{
  "schema_version": 1,
  "kind": "MEAL",
  "status": "OK",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 급식식단정보",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2026-10-19",
    "meal_type": null,
    "to": "2026-10-19"
  },
  "data": {
    "meals": [
      {
        "calories": "1167.9 Kcal",
        "date": "2026-10-19",
        "dishes": [
          {
            "allergens": [1, 2, 5, 6, 10, 13, 15, 16, 18],
            "name": "갈릭버터볶음밥"
          },
          {
            "allergens": [1, 2, 5, 6, 9, 10, 13, 15, 16],
            "name": "김치부대볶음"
          },
          {
            "allergens": [5],
            "name": "돌김자반"
          },
          {
            "allergens": [2, 5, 6],
            "name": "아몬드후레이크/첵스초코"
          },
          {
            "allergens": [],
            "name": "미니사과"
          }
        ],
        "meal_type": "조식"
      },
      {
        "calories": "999.8 Kcal",
        "date": "2026-10-19",
        "dishes": [
          {
            "allergens": [],
            "name": "흑미밥"
          },
          {
            "allergens": [5, 6, 10, 13],
            "name": "돼지고기짜글이"
          },
          {
            "allergens": [1, 2, 5, 6],
            "name": "캐릭터찐빵"
          },
          {
            "allergens": [1, 5, 6, 8],
            "name": "숙주맛살볶음"
          },
          {
            "allergens": [5, 6, 10, 13],
            "name": "연탄불고기/파채"
          },
          {
            "allergens": [9],
            "name": "깍두기"
          }
        ],
        "meal_type": "중식"
      },
      {
        "calories": "876.2 Kcal",
        "date": "2026-10-19",
        "dishes": [
          {
            "allergens": [5],
            "name": "잡곡밥"
          },
          {
            "allergens": [5, 6, 9, 13, 17, 18],
            "name": "나가사끼짬뽕탕"
          },
          {
            "allergens": [5, 6, 13, 17],
            "name": "오징어두부두루치기"
          },
          {
            "allergens": [1, 2, 5, 6, 10, 12, 13, 15, 16],
            "name": "쫄깃한돈피자튀김"
          },
          {
            "allergens": [9],
            "name": "열무김치"
          }
        ],
        "meal_type": "석식"
      }
    ]
  }
}
```

`OK` — 끼니를 지정한 하루, 오래된 데이터(`STALE_WARNING`), 열량 없음(`null`), 이름 안의 괄호, 알레르기 없는 메뉴:

<!-- contract-example: meal-ok-stale-lunch-only -->
```json
{
  "schema_version": 1,
  "kind": "MEAL",
  "status": "OK",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 급식식단정보",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "STALE_WARNING",
  "query": {
    "from": "2026-10-21",
    "meal_type": "중식",
    "to": "2026-10-21"
  },
  "data": {
    "meals": [
      {
        "calories": null,
        "date": "2026-10-21",
        "dishes": [
          {
            "allergens": [1, 5, 6, 13, 16],
            "name": "땡초주먹밥(셀프)"
          },
          {
            "allergens": [15, 16],
            "name": "양지쌀국수"
          },
          {
            "allergens": [9],
            "name": "배추겉절이"
          },
          {
            "allergens": [],
            "name": "미니사과"
          }
        ],
        "meal_type": "중식"
      }
    ]
  }
}
```

`NO_DATA` — NEIS가 다음 날 이후까지 게시했는데 일요일에는 급식이 없다:

<!-- contract-example: meal-no-data -->
```json
{
  "schema_version": 1,
  "kind": "MEAL",
  "status": "NO_DATA",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 급식식단정보",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2026-10-25",
    "meal_type": null,
    "to": "2026-10-25"
  },
  "data": {
    "published_through": "2026-10-26"
  }
}
```

`NOT_YET_PUBLISHED` — 아직 게시되지 않은 날짜(알 수 없다):

<!-- contract-example: meal-not-yet-published -->
```json
{
  "schema_version": 1,
  "kind": "MEAL",
  "status": "NOT_YET_PUBLISHED",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 급식식단정보",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2026-11-09",
    "meal_type": null,
    "to": "2026-11-09"
  },
  "data": {
    "published_through": "2026-10-26"
  }
}
```

`OUT_OF_WINDOW` — 캐시한 학년도 밖의 날짜:

<!-- contract-example: meal-out-of-window -->
```json
{
  "schema_version": 1,
  "kind": "MEAL",
  "status": "OUT_OF_WINDOW",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 급식식단정보",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2027-03-03",
    "meal_type": null,
    "to": "2027-03-03"
  },
  "data": {
    "window": {
      "from": "2026-03-01",
      "to": "2027-02-28"
    }
  }
}
```

범위 조회의 예시는 파일로만 둔다(길어서 이 절에 싣지 않으며 위와 같은 테스트가 검증한다): `meal-ok-week-with-no-data-day.json`(주간, 일요일은 `NO_DATA`로 `missing_days`에 적힌다), `meal-ok-week-partially-published.json`(주간, 게시된 날만 `meals`에 있고 나머지는 `NOT_YET_PUBLISHED`), `meal-not-yet-published-week.json`(범위 전체가 게시 전 — `missing_days` 필수).

#### `answer` 본문 (규칙만 계약이고, 문구는 계약이 아니다)

급식 `STRUCTURED_ANSWER`의 `answer`는 모델 없이 결정론적으로 만든 평문이며 `structured`와 같은 값에서 만들어진다. 계약인 것은 다음뿐이다:

```
출처·시각        마지막 줄은 `출처: NEIS 교육정보 개방 포털(급식식단정보) · 마지막 확인 YYYY-MM-DD HH:MM (KST)` — 항상, 모든 status에서
알레르기 번호     NEIS 원본 번호를 메뉴 이름 뒤 `(1.2.5)` 형태로 그대로 싣는다
오래된 데이터     `freshness`가 STALE_WARNING이면 출처 줄 바로 앞에 경고 한 줄(`※ 마지막 확인 이후 시간이 지난 데이터입니다. …`)
없는 날           범위 조회의 missing_days는 상태별로 날짜를 나열한다(없음 / 아직 게시되지 않음 / 기간 밖)
만들지 않는 것     `structured`에 없는 끼니·메뉴·날짜를 본문에 쓰지 않는다
```

본문의 나머지 문구(머리 문장 등)는 구현의 몫이며 client가 파싱하지 않는다(§5.3).

#### 질문 연결

급식 질문의 인식은 규칙 기반이며 보수적이다. 질문은 셋 중 하나로 분류된다 — 지원하는 급식 질문(`SUPPORTED_MEAL`), 급식 질문임이 분명하지만 읽지 못하는 형태(`UNSUPPORTED_MEAL`), 급식 질문이 아님(`NOT_MEAL`). `SUPPORTED_MEAL`은 다음을 모두 만족할 때만이다: 날짜 표현이 정확히 하나(`오늘` · `내일` · `이번 주` · `YYYY-MM-DD` · `YYYY년 M월 D일` · `M월 D일`)이고, 급식 단어(급식 · 식단 · 점심 · 중식 · 조식 · 석식, 그리고 식사 단어와 함께인 아침 · 저녁)가 있고, 메뉴가 아닌 질문(시간 · 신청 · 급식비 …)이나 읽지 못하는 날짜(어제 · 모레 · 다음 주 · 요일 …)가 없고, 끼니는 최대 하나일 때만이다. 날짜는 한국 시간(KST)이고 연도가 없으면 현재 학년도(3월~2월) 안에서 읽으며 존재하지 않는 날짜는 라우팅하지 않는다. 후속 질문("내일은?")은 인식하지 않는다. 메뉴가 아닌 질문(급식비 · 점심시간 · 급식 알레르기 신청 · 급식실 위치 등)은 날짜 표현과 상관없이 `NOT_MEAL`이며 지금까지와 똑같이 검색 경로로 간다. 급식 단어가 있고 위 조건 중 **날짜·끼니 조건만** 어긋난 질문(읽지 못하는 날짜 표현, 날짜 둘, 끼니 둘, 존재하지 않는 날짜, 메뉴를 묻지만 날짜가 없음)은 `UNSUPPORTED_MEAL`이다. 문서 코퍼스에는 급식 메뉴가 없어 검색 경로가 그럴듯한 틀린 메뉴를 만들어 낼 수 있으므로, 이 질문은 검색·모델을 거치지 않고 **고정 안내문**으로 답한다. 응답은 새 유형이 아니라 기존 `INSUFFICIENT_EVIDENCE`(§5.2: `citations = []`, `structured` 없음)이고, 본문은 지원하는 표현(`오늘` · `내일` · `이번 주` · `10월 23일` · `2026-10-23`)을 안내하며 메뉴·날짜·출처를 담지 않는다. 캐시는 읽지 않으므로 캐시 상태와 무관하다. 저장·멱등성·turn 상태는 다른 답변과 같다(`COMPLETED`). 이것은 System Failure의 변환이 아니다(§31). 요청 처리 중에 NEIS를 호출하지 않는다 — 캐시 파일만 읽는다. 캐시가 없거나 손상되었거나 거절 한도를 넘으면 turn은 `FAILED`(System Failure, `INTERNAL_ERROR`)이며 `NO_DATA`나 `INSUFFICIENT_EVIDENCE`로 답하지 않는다.


### 5.4.2 `kind: "SCHEDULE"` — 학사일정 (`schema_version` 1)

`kind`가 `SCHEDULE`인 `structured`의 정본 계약이다. 학사일정 `structured`는 아래 값만 가지며, **이 절에 없는 key를 만들어 내지 않는다**(producer의 whitelist). 모르는 key는 client가 무시한다(§5.4 Client의 책임). 급식(§5.4.1)과 `structured` 봉투(공통 필드)의 규칙은 같고, `query`·`status`·`data`의 의미는 학사일정에 맞게 따로 정한다 — 급식의 의미를 그대로 옮기지 않았다.

**무엇을 보장하고 무엇을 보장하지 않는가.** 이 응답의 일정은 **NEIS가 등록한 학사일정을 NEIS가 준 그대로** 전달한 것이다. 학교 공식 연간 학사일정(PDF)과 **대조하지 않았다**: 대조 기준 데이터(수작업 전사본)가 아직 사람 검수 전이고, 그 사용을 정하는 결정(`structured-lookup-response-contract.md` §8 D-5 · D-6)이 열려 있다. 그래서 `source`에는 `cross_check` key가 없고, `answer` 본문은 항상 "학교 공식 학사일정과 대조하지 않았다"는 고정 문장을 싣는다. 이 절의 `events`에는 `confirmed`·`classification` 같은 대조 결과 key가 **없다**. 대조 결과를 싣는 것은 이 계약의 호환되는 확장(선택 key 추가)으로 나중에 정한다.

**정본과 검증.** 예시 JSON은 `docs/product/contracts/structured-schedule-v1/`의 파일이고 이 절의 예시는 그 파일과 **바이트 단위로 같다**. Backend 계약 테스트(`tests_app/test_structured_schedule_contract.py`)는 ① 실제 학사일정 조회 경로(NEIS 행 → 스냅샷 → `ScheduleLookup` → 투영 → API mapper)의 결과가 파일과 같은지, ② 이 절의 규칙만으로 쓴 독립 검사기(`tests_app/structured_schedule_reference.py`)가 파일을 통과시키고 변형은 거부하는지, ③ 이 절의 예시가 파일과 같은지 확인한다. 파일 묶음의 SHA-256은 다음과 같이 고정한다:

```
contract bundle sha256   ba4ff4fdb87130b5982158c79a51a593e070be32a5420f7d835b114e1d9ff6df
                         (파일을 이름 순으로, 각각 `이름 NUL 내용 NUL`을 이어 해시한다)
```

> **Frontend 상태(2026-11-06 확인).** 프런트엔드(`D-ask_Web-v2` `src/mappers/structured.ts`)는 `kind: "SCHEDULE"`을 이미 읽지만, 이 계약이 아니라 **이전 설계 초안**의 형상(`data.items[]` + `confirmed` 불리언)을 기대한다. 이 계약의 `data.events[]`는 그 파서가 해석하지 않으므로 학사일정은 카드 없이 `answer` 본문과 출처로 표시된다(깨지거나 잘못 표시되지는 않는다 — 미확정/확정으로 오표시되지 않는다). 카드 표시와 프런트엔드 계약 테스트(이 파일 묶음의 사본과 해시 고정)는 **프런트엔드 후속 작업**이며, 이 저장소는 프런트엔드를 변경하지 않았다.

**변환 계층.** 급식과 같다 — `ScheduleRecord` · `RangeLookup`을 이 계약으로 바꾸는 일은 Application 계층(`dask.application.structured_schedule`)이 한 번 한다. `ScheduleRecord`의 `academic_year` · `neis_loaded_on` · record 단위 `source`는 v1 계약에 싣지 않는다.

#### 공통 필드

```
schema_version  1                          정수
kind            "SCHEDULE"
source.kind     "NEIS_OPENAPI"
source.name     "NEIS 교육정보 개방 포털 학사일정"
source.organization  string | null         일정을 제공하는 학교의 이름. 설정에서 오며 알 수 없으면 null
as_of           UTC instant, `Z`로 끝남      캐시의 마지막 **성공** 수집 시각(마지막 시도·변경 시각이 아니다)
freshness       "FRESH" | "STALE_WARNING"  급식과 같다(기본 48시간 초과 시 STALE_WARNING, 7일 초과 거절)
```

#### `query` — 질문이 해석된 조회 조건

```
from   YYYY-MM-DD   조회 시작일(포함)
to     YYYY-MM-DD   조회 종료일(포함). 하루 조회는 from = to
grade  1 | 2 | 3 | null   학년을 지정했으면 그 학년, 아니면 null
세 key 모두 필수. from <= to 이고 범위는 31일 이하다
```

날짜는 시간대가 없는 달력 날짜(한국 학교의 날짜)다. "오늘·내일·이번 주"를 날짜로 바꾸는 규칙(KST, 주 = 월~일)은 질문 해석의 몫이다. `grade`는 이 학교의 학년(1–3)만 허용한다: NEIS의 4–6학년 칸은 이 학교의 모든 행에서 `*`이므로 그 학년으로 묻는 일정은 항상 "없음"이 되어 잘못된 답이 된다.

#### `status`와 `data`

| `status` | 뜻 | `data` (필수 key) | 선택 key |
|---|---|---|---|
| `OK` | 범위 안에 NEIS에 등록된 일정이 하나 이상 있다(학년을 지정했으면 그 학년에 `Y`인 일정) | `events` (1개 이상), `window` | `omitted_by_grade` |
| `NO_DATA` | 범위의 일부 이상이 캐시한 학년도 안에 있고, 그 안에서 NEIS에 등록된 일정이 없다(학년을 지정했으면 그 학년에 `Y`인 일정이 없다) | `window` | `omitted_by_grade` |
| `OUT_OF_WINDOW` | 범위 전체가 캐시한 학년도 밖이다 — **알 수 없다** | `window` | — |

- `NOT_YET_PUBLISHED`는 **쓰지 않는다.** 급식은 날짜별로 게시되어 "마지막 게시일"이 의미를 갖지만, 학사일정은 학년도 전체가 한꺼번에 게시된다. 마지막 **행사** 날짜는 게시 시점의 표지가 아니므로, 그 뒤의 평범한 주를 "아직 게시되지 않음"이라고 말하면 거짓이 된다. 캐시한 학년도 안에서 일정이 없는 날은 `NO_DATA`("NEIS에 등록된 일정이 없다")이며, 이것이 데이터가 말할 수 있는 전부다 — "그날 아무 일도 없다"는 보증이 아니다.
- `OUT_OF_WINDOW`: 캐시한 학년도(3월 1일~다음 해 2월 말)의 밖이다. 없다는 뜻이 아니라 모른다는 뜻이다. 범위가 학년도 경계를 걸치면(일부만 밖) `OK` 또는 `NO_DATA`이며 `window`와 `query`를 비교하면 밖의 날을 알 수 있다.
- `data.window` = `{ "from", "to" }`(날짜): 캐시가 다루는 기간. **모든 status에 필수**다. 소비자는 이것으로 "일정이 없다"가 어느 기간에 대한 말인지 안다.
- `data.omitted_by_grade`: `query.grade`가 있을 때만, 그리고 범위 안의 일정 중 그 학년이 `Y`가 아니라서 뺀 개수가 1 이상일 때만 둔다(정수). 학년을 지정하지 않았거나 뺀 일정이 없으면 key가 없다.
- 일정이 없는 상태(`NO_DATA` · `OUT_OF_WINDOW`)에서는 `events` key가 없다. 일정을 지어내거나 다른 날의 일정을 채우지 않는다.

#### `data.events[]` — 필드 타입과 누락 처리

```
date           string  YYYY-MM-DD, 실제 존재하는 달력 날짜. 필수. query.from..to 안, data.window 안
event_name     string  필수. 공백만이 아니고 500 code point 이하. NEIS `EVENT_NM` 그대로
event_content  string  필수. NEIS `EVENT_CNTNT` 그대로. 없으면 빈 문자열 "" (null이 아니고 key를 생략하지도 않는다). 500 code point 이하
day_type       string  필수. NEIS `SBTR_DD_SC_NM` 그대로(예: "휴업일" · "공휴일" · "해당없음"). 이 계약은 값의 집합을 닫지 않는다. 500 code point 이하
grade_flags    object  필수. key는 "1".."6", 값은 NEIS가 준 "Y" 또는 "N"뿐이다. 그 밖의 값(`*`, 빈 값)인 학년은 key를 두지 않는다 — 해석하지 않는다
```

- 정렬: `events`는 `(date, event_name)` 오름차순이며 그 쌍은 한 번만 나온다.
- **학년별 적용 여부.** `Y` = 그 학년에 해당, `N` = 해당하지 않음. NEIS의 `*`는 의미가 이 저장소에서 검증되지 않았으므로 `Y`로도 `N`으로도 읽지 않고 key를 생략한다(이 학교의 실제 스냅샷에서는 4–6학년 칸이 전부 `*`다 — 2026-11-06 관찰). 학년을 지정한 질문(`query.grade`)은 그 학년이 정확히 `Y`인 일정만 `events`에 싣는다. 그 학년이 `N`이거나 `Y`·`N`이 아닌 일정은 빼고 개수를 `omitted_by_grade`에 둔다. 학년을 지정하지 않으면 모든 일정을 싣고 `grade_flags`가 학년별 표시를 그대로 보여 준다.
- **같은 날 여러 행사.** 한 날짜에 행사가 여럿이면 각각 별개의 `events` 항목이다. 합치거나 이름을 바꾸지 않는다. 같은 `(date, event_name)`이 서로 다른 내용으로 NEIS에서 오면 스냅샷 수집 단계가 거부하므로(`NeisSchemaError`) 이 계약에는 중복이 도달하지 않는다.
- **마지막 행사 날짜는 게시일이 아니다.** 어떤 필드도 "마지막 행사 날짜"를 게시 표지로 싣지 않는다.
- 한도(계약): `events` 200개 이하, 범위 31일 이하, 모든 문자열 500 code point 이하이며 NUL이 없다. 한도를 넘는 값은 producer가 **자르거나 일부만 싣지 않고** 응답을 만들지 않는다(System Failure). Consumer는 한도를 넘거나 형상이 틀린 `data`를 통째로 해석하지 않고 `answer` 본문으로 돌아간다.
- 이 계약의 값에 **소수(float)는 없다**: 숫자는 `schema_version` · `query.grade` · `omitted_by_grade`의 정수뿐이다.

#### 예시

`OK` — 하루, 같은 날 행사 둘 (한 건은 휴업일):

<!-- schedule-contract-example: schedule-ok-day -->
```json
{
  "schema_version": 1,
  "kind": "SCHEDULE",
  "status": "OK",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 학사일정",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2026-11-06",
    "grade": null,
    "to": "2026-11-06"
  },
  "data": {
    "events": [
      {
        "date": "2026-11-06",
        "day_type": "휴업일",
        "event_content": "",
        "event_name": "재량휴업일",
        "grade_flags": {
          "1": "Y",
          "2": "Y",
          "3": "Y"
        }
      },
      {
        "date": "2026-11-06",
        "day_type": "해당없음",
        "event_content": "",
        "event_name": "프로젝트 발표회",
        "grade_flags": {
          "1": "N",
          "2": "Y",
          "3": "Y"
        }
      }
    ],
    "window": {
      "from": "2026-03-01",
      "to": "2027-02-28"
    }
  }
}
```

`NO_DATA` — 캐시한 학년도 안이지만 NEIS에 등록된 일정이 없는 날:

<!-- schedule-contract-example: schedule-no-data -->
```json
{
  "schema_version": 1,
  "kind": "SCHEDULE",
  "status": "NO_DATA",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 학사일정",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2026-11-08",
    "grade": null,
    "to": "2026-11-08"
  },
  "data": {
    "window": {
      "from": "2026-03-01",
      "to": "2027-02-28"
    }
  }
}
```

`OUT_OF_WINDOW` — 캐시한 학년도 밖:

<!-- schedule-contract-example: schedule-out-of-window -->
```json
{
  "schema_version": 1,
  "kind": "SCHEDULE",
  "status": "OUT_OF_WINDOW",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 학사일정",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-10-19T06:00:00Z",
  "freshness": "FRESH",
  "query": {
    "from": "2027-03-03",
    "grade": null,
    "to": "2027-03-03"
  },
  "data": {
    "window": {
      "from": "2026-03-01",
      "to": "2027-02-28"
    }
  }
}
```

나머지 예시는 파일로만 둔다(위와 같은 테스트가 검증한다): `schedule-ok-week-with-quiet-days.json`(주간, 일정이 없는 날이 섞임), `schedule-ok-grade-filtered.json`(2학년 지정 — `omitted_by_grade`), `schedule-ok-stale.json`(`STALE_WARNING`), `schedule-ok-partly-outside-window.json`(학년도 경계를 걸친 주), `schedule-no-data-grade-filtered.json`(1학년 지정 — 그 날 일정이 전부 다른 학년용이라 `NO_DATA`와 `omitted_by_grade`).

#### 오류 — System Failure

급식과 같다(§5.4 "상태의 범위", System-Architecture §31). 학사일정 캐시가 없거나 손상되었거나 거절 한도(기본 7일)를 넘으면 응답이 아니라 System Failure(`INTERNAL_ERROR`, turn `FAILED`)이며 `NO_DATA` · `INSUFFICIENT_EVIDENCE`로 답하지 않는다. 계약이 담을 수 없는 값(한도 초과)도 같다. 학사일정 캐시만 없고 급식 캐시는 정상이면 학사일정 질문만 실패하고 급식 질문은 그대로 답한다(두 데이터는 별개 스냅샷이다).

#### `answer` 본문 (규칙만 계약이고, 문구는 계약이 아니다)

학사일정 `STRUCTURED_ANSWER`의 `answer`는 모델 없이 결정론적으로 만든 평문이며 `structured`와 같은 값에서 만들어진다(같은 스냅샷 · 질문 · 기준 시각이면 같은 글). 계약인 것은 다음뿐이다:

```
출처·시각        마지막 줄은 `출처: NEIS 교육정보 개방 포털(학사일정) · 마지막 확인 YYYY-MM-DD HH:MM (KST)` — 항상, 모든 status에서
대조 안내        출처 줄 앞에 "NEIS에 등록된 정보이며 학교 공식 학사일정과 대조하지 않았다"는 고정 문장 — 항상, 모든 status에서
오래된 데이터     `freshness`가 STALE_WARNING이면 출처 줄 바로 앞(대조 안내 뒤)에 경고 한 줄(`※ 마지막 확인 이후 시간이 지난 데이터입니다. …`)
행사·학년        `structured.events`의 행사명과, `Y`인 학년을 본문에 싣는다. 휴업일/공휴일이면 그 표시를 붙인다
없는 날          범위 조회에서 일정이 없는 날과 조회 기간 밖인 날은 따로 나열한다
만들지 않는 것     `structured`에 없는 행사·날짜·학년을 본문에 쓰지 않는다
```

#### 질문 연결

학사일정 질문의 인식은 급식과 마찬가지로 규칙 기반이며 보수적이다. 질문은 셋 중 하나다 — `SUPPORTED_SCHEDULE`, 학사일정 요청임이 분명하지만 읽지 못하는 형태(`UNSUPPORTED_SCHEDULE`), 학사일정 질문이 아님(`NOT_SCHEDULE`). 급식 단어(급식 · 식단 · 점심 · 중식 · 조식 · 석식 · 메뉴 · 반찬)가 있으면 항상 `NOT_SCHEDULE`이다 — 급식 라우터는 급식 단어를 요구하고 학사일정 라우터는 금지하므로 한 질문을 두 경로가 동시에 처리하지 않는다.

- `SUPPORTED_SCHEDULE`은 다음을 모두 만족할 때만이다: 일정 단어(강한 말: 학사일정 · 학교 일정 · 학교 행사 · 교내 일정/행사 · 행사 일정, 또는 약한 말: 일정 · 행사)가 있고, 지원하는 날짜 표현이 정확히 하나(`오늘` · `내일` · `이번 주` · `YYYY-MM-DD` · `YYYY년 M월 D일` · `M월 D일`)이며, 읽지 못하는 날짜(어제 · 모레 · 다음 주 · 이번 달 · 요일 · 학기 · 부터 …)가 없고, 질문을 다른 것으로 바꾸는 말(규정 · 신청 · 방법 · 성적 같은 행정 질문, 시험 · 방학 · 개학 · 졸업 같은 특정 행사 질문, 시간 · 몇 시 · 언제 · 시간표 · 수업, `N반`)이 없고, 학년은 많아야 하나이며 1–3일 때이다.
- 강한 말이 있고 위 조건 중 **날짜·학년 조건만** 어긋난 질문(읽지 못하는 날짜, 날짜 둘, 존재하지 않는 날짜, 날짜 없음, 4학년, 학년 둘)은 `UNSUPPORTED_SCHEDULE`이며 검색·모델 없이 **고정 안내문**으로 답한다. 응답은 기존 `INSUFFICIENT_EVIDENCE`(§5.2: `citations = []`, `structured` 없음)이고, 캐시를 읽지 않으므로 캐시 상태와 무관하다. 약한 말만 있는 질문은 `UNSUPPORTED_SCHEDULE`이 되지 않는다 — 검색 경로가 답할 수 있는 질문을 가로채지 않기 위해 `NOT_SCHEDULE`이다.
- 따라서 "다음 시험 언제야?" · "다음 방학은 언제야?" · "학교 행사 참여 규정이 뭐야?" · "체험학습 신청 방법 알려줘" · "시험 성적 처리 기준이 뭐야?"는 `NOT_SCHEDULE`이며 지금까지와 똑같이 검색 경로로 간다. "2학년 1반 내일 시간표 알려줘"도 `NOT_SCHEDULE`이지만 검색 경로로 가지 않는다 — 시간표 조회 질문은 §5.4.3의 고정 안내문으로 답한다. 후속 질문("내일은?")은 인식하지 않는다.
- 요청 처리 중에 NEIS를 호출하지 않는다 — 캐시 파일만 읽는다.

#### 이 계약이 아직 정하지 않는 것

```
시간표 조회                       §5.4.4 (기본 꺼짐. 꺼진 배포의 조회 질문은 §5.4.3의 고정 안내문)
학사일정의 공식 PDF 대조 표시      후속(선택 key 추가). D-5 · D-6 승인 후
```

### 5.4.3 시간표 질문 — 고정 안내문 (`STRUCTURED_ANSWER`가 아니다)

수업 시간표는 **기본적으로 조회하지 않는다**: 이 절의 동작이 기본이며, 시간표 조회가 켜지지 않은 배포(기본 설정)에서는 이 절이 전부다 — NEIS 시간표(`hisTimetable`) 호출도, 스냅샷 읽기도, 캐시 읽기도 없다. 이 절은 시간표를 보여 달라는 질문이 검색 경로로 가서 근거 없는 답을 만들지 않게 하는 규칙이다 — 문서 코퍼스에 시간표가 없으므로(AGENTS.md §3) 검색과 생성은 그럴듯하지만 틀린 시간표만 만들 수 있고, 그만큼 오래 걸린다. 시간표 조회가 켜진 배포에서도 이 안내문은 사라지지 않는다: 읽을 수 없는 형태의 질문, 아직 검증되지 않은 학급·스냅샷에 대한 질문은 같은 안내문(또는 §5.4.4의 사유별 안내)으로 답한다. 조회가 만드는 응답은 §5.4.4다.

#### 응답

기존 `INSUFFICIENT_EVIDENCE`(§5.2)를 그대로 쓴다. 새 `result_type`도 새 필드도 없다.

```json
{
  "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
  "answer": "현재 D-ask에서는 수업 시간표 조회를 지원하지 않습니다. 정확한 시간표는 학교에서 제공하는 공식 시간표를 확인해 주세요.",
  "result_type": "INSUFFICIENT_EVIDENCE",
  "citations": []
}
```

```
HTTP            200 OK. 오류도 System Failure도 아니다 — 질문을 이해했고, 이 서비스가 답하지 않는다는 것이 정직한 답이다(§5.2, §31)
citations       []
structured      없다
검색·모델        호출하지 않는다 — 생성도, 후속 질문의 문맥화(System-Architecture §34)도 부르지 않는다
NEIS·캐시        읽지 않는다. 캐시 상태와 무관하다
저장·재생        다른 turn과 같다. 같은 `turn_id`는 저장된 안내문을 다시 돌려준다(§4.3.1)
answer 문구      규칙만 계약이고 문구는 계약이 아니다(§5.4.1과 같다). client는 `result_type`과 `citations`만 본다
```

안내문은 질문의 어떤 부분도 되풀이하지 않는다 — 학년 · 반 · 날짜 · 교시를 말하지 않는다. 아무것도 조회하지 않았기 때문이다.

#### 질문 연결

규칙 기반이며 보수적이다. 질문은 둘 중 하나다 — 시간표 조회 요청(`TIMETABLE_LOOKUP`), 그 밖(`NOT_TIMETABLE`). 급식(§5.4.1)과 학사일정(§5.4.2) 다음 순서로 묻는다. 세 경로는 한 질문을 둘 이상이 처리하지 않는다 — 급식 라우터는 `시간` · `수업`을 금지하고, 학사일정 라우터는 `시간` · `교시` · `수업` · `N반`을 금지하며, 시간표 라우터는 급식 단어와 일정 단어를 금지한다.

- `TIMETABLE_LOOKUP`은 다음 중 하나를 만족하고 **아래의 말이 없을 때만**이다: `시간표`가 있다 · `N교시`와 질문 말(뭐 · 무슨 · 어떤 · 과목)이 함께 있다 · `수업`과 질문 말이 함께 있고 날짜 또는 반(`N반`) 표현이 있다. 학년만으로는 부족하다 — "2학년 수업 무슨 과목 있어?"는 학년이 무엇을 배우는지 묻는 교육과정 질문이다.
- 다음 말이 있으면 `NOT_TIMETABLE`이며 지금까지와 똑같이 검색 경로로 간다.
  - 행정 · 방법 · 장소: 규정 · 신청 · 방법 · 기준 · 절차 · 서류 · 제출 · 어떻게 · 어디 · 왜 · 누가 · 가능 · 허용 · 금지 · 공지 · 모집 · 비용 · 수업료
  - 수업의 길이나 시각: 몇 시 · 시작 · 종료 · 끝나 · 수업 시간 · 쉬는 시간
  - 다른 주제(문서 코퍼스가 다루거나 수업 시간표가 아닌 것): 시험 · 고사 · 수행평가 · 방학 · 개학 · 방과후 · 동아리 · 체험학습 · 면담 · 상담 · 교육과정 · 편성 · 시수 · 학점 · 이수 · 수강 · 납부 · 면접 · 전형 · 입학 · 졸업 · 원서 · 합격 · 캠프 · 기숙사 · 생활관 · 점호 · 귀사 · 자습 · 셔틀 · 통학 · 대회 · 축제 · 수련회 · 수학여행 · 소풍 · 설명회 · 오리엔테이션 · 공연 · 발표
  - 급식 단어(급식 · 식단 · 점심 · 중식 · 조식 · 석식 · 메뉴 · 반찬 · 아침 · 저녁) · 일정 단어(일정 · 행사 · 학사): 섞인 질문은 지금 가는 경로에 남는다. 급식 라우터와 학사일정 라우터가 시작하는 단어를 모두 막으므로 세 경로가 한 질문을 둘 이상 처리하는 일은 처리 순서와 무관하게 없다
- 시간표가 **바뀌었는지** 묻는 질문("내일 시간표 바뀌었어?")은 조회이므로 안내문이다. 바꾸는 **방법 · 신청 · 규정**을 묻는 질문은 행정 질문이므로 검색 경로다.
- 날짜 · 학년 · 반은 읽지 않는다. 빠져 있어도 같은 안내문이다.
- 후속 질문("내일은?")은 인식하지 않고, 시간표 단어가 없는 질문("내일 뭐 배워?")도 인식하지 않는다. 띄어 쓴 `시간 표`, 영문 표기, 숫자 없는 `마지막 교시`, `몇 교시까지`도 인식하지 않는다 — 모두 검색 경로로 간다. 규칙 기반 라우터의 알려진 한계다.
- 기능 플래그(`DASK_STRUCTURED_LOOKUP_ENABLED`)가 꺼진 배포에서는 이 경로가 없다 — 시간표 질문도 지금까지와 똑같이 검색 경로로 간다.
- 시간표 조회(`DASK_STRUCTURED_TIMETABLE_ENABLED`)가 꺼진 배포(기본)에서는 `TIMETABLE_LOOKUP`인 질문이 날짜 · 학년 · 반을 읽지 않고 위 안내문 하나로 답한다. 켜진 배포에서는 같은 질문 분류(게이트)를 거친 뒤 §5.4.4가 날짜 · 학년 · 반 · 교시를 읽는다.

```
안내문          "오늘 시간표" · "2학년 1반 내일 시간표" · "이번 주 시간표" · "오늘 1교시 뭐야?" · "오늘 수업 뭐 있어?" · "내일 시간표 바뀌었어?" · "시간표 알려줘"
검색 경로        "시간표는 어디서 확인해?" · "수업 시간 변경 규정" · "시간표 변경 신청 방법 알려줘" · "1교시 몇 시에 시작해?" · "기말고사 시간표" · "방과후 시간표" · "2학년 교육과정 시간표"
```

### 5.4.4 `kind: "TIMETABLE"` — 학급 시간표 (`schema_version` 1)

`kind`가 `TIMETABLE`인 `structured`의 정본 계약이다. 시간표 `structured`는 아래 값만 가지며, **이 절에 없는 key를 만들어 내지 않는다**(producer의 whitelist). 모르는 key는 client가 무시한다(§5.4 Client의 책임). `structured` 봉투(공통 필드)의 규칙은 급식(§5.4.1) · 학사일정(§5.4.2)과 같고, `query` · `status` · `data`의 의미는 시간표에 맞게 따로 정한다.

#### 활성화 — 기본 꺼짐, 두 가지가 모두 있어야 켜진다

```
DASK_STRUCTURED_TIMETABLE_ENABLED            기본 false. true여도 아래 검증 기록 없이는 시작하지 않는다
DASK_STRUCTURED_TIMETABLE_VERIFICATION_FILE  절대 경로. NEIS 시간표를 학교 공식 시간표와 대조한 기록(JSON, schema 2)
```

- 둘 중 하나라도 없으면 이 절의 응답은 만들어지지 않고, 시간표 질문은 §5.4.3의 고정 안내문으로 답한다(기본 설정과 같다). 플래그만 켜면 시작이 거부된다. 검증 기록 경로는 플래그가 꺼져 있으면 무시되므로, 되돌릴 때는 플래그만 끄면 된다.
- **검증되는 것은 학급의 하루다.** 기록은 대조 결과의 **장부**이며, 각 검증(verification)은 누가(승인자 2명 이상) · 언제 · 무엇과 대조했는지(공식 자료의 종류, 설명, 제공자, 제공일, 파일 SHA-256) · 몇 개의 (학년, 반, 날짜)를 비교했고 설명되지 않은 불일치가 0건이었는지 · 설명된 불일치는 하나씩 누가 승인했는지 · 증거 보고서의 SHA-256, 그리고 **검증된 날마다** 공식 자료가 수업을 적었는지(`LESSONS`) 수업 없음이라고 **명시**했는지(`NO_LESSON`)와 그날 NEIS가 가진 내용의 해시(`entries_sha256`)를 적는다. 대조한 스냅샷의 `created_at`·`content_sha256`은 증거로만 남고 요청 시점에 비교하지 않는다. 모르는 key나 빠진 key가 있으면 받지 않는다.
- **공식 자료에 없는 날은 검증 범위 밖이다.** 수업 없음으로 보지 않는다. 공식 CSV가 `NO_LESSON`으로 적은 날만 "수업 없음으로 검증된 날"이다.
- **날의 해시**는 그 학급·날짜의 **모든 `(교시, 과목)`**을 (교시, 과목) 순으로 정렬해 JSON(키 정렬, 공백 없음, UTF-8)으로 직렬화한 SHA-256이다. 같은 교시의 여러 레코드와 같은 쌍의 반복도 **그대로 센다**(합치지 않는다). 학년·반(정규화한 이름)·날짜가 함께 들어가 다른 날로 옮길 수 없고, 과목은 NEIS 문자열 그대로(공백·정규화 없음)다. 스냅샷 전체의 해시는 수집 기간이 움직일 때마다 바뀌므로 비교하지 않는다.
- **검증된 날만 답한다.** 요청의 **모든 날**(첫 날부터 마지막 날까지)을 날짜 순으로 판정하고, 답하지 못하는 첫 날이 이유를 정한다. (1) 질문한 학급이 어떤 usable 검증에도 없으면 스냅샷을 읽지 않고 학급 전용 안내문. (2) 스냅샷을 읽은 뒤, 날마다:
  - **검증된 적이 없는 날은 NEIS가 무엇을 가졌든 `DATE_NOT_VERIFIED`로 닫는다** — 레코드가 있든 없든, 아직 등록되지 않았든, 수집 기간 안이든 밖이든 마찬가지다. "공식 자료가 다루지 않음"을 "아무것도 없음"으로 답하지 않는다.
  - `LESSONS`로 검증된 날은 NEIS가 지금 레코드를 가졌고(`OK`) 해시가 같을 때만 답한다.
  - `NO_LESSON`으로 검증된 날은 NEIS가 답할 수 있는 날인데 레코드가 없을 때(`NO_DATA`)만 답한다.
  - 그 밖은 `DATA_CHANGED`: 레코드가 달라졌거나 사라졌거나, 날이 아직 등록되지 않은 날이 되었거나, 수집 기간이 지나갔거나, 학급이 없어졌다 — 대조한 내용이 지금 NEIS의 것임을 보일 수 없다.
  - 여러 날을 묻는 요청은 한 날이라도 답하지 못하면 전체가 닫힌다(부분 응답으로 오해하지 않도록).
  - 따라서 게이트가 켜진 서비스가 내보내는 status는 `OK`와 `NO_DATA`(수업 없음으로 검증된 날)뿐이다. `NOT_YET_PUBLISHED` · `OUT_OF_WINDOW` · `CLASS_NOT_FOUND`는 이 계약에 남아 있지만 누구도 검증할 수 없는 날을 말하므로 검증된 서비스는 그 응답을 만들지 않는다.
  - 검증 기록의 한 날은 공식 자료가 수업을 적었으면(`LESSONS`) NEIS의 해시가 빈 날의 해시가 아니어야 하고, 수업 없음이라고 적었으면(`NO_LESSON`) 정확히 빈 날의 해시여야 한다. 공식은 수업 없음인데 NEIS에 행이 있는 날, 공식은 수업인데 NEIS에 행이 없는 날은 설명으로 받아들일 수 없다(그런 날은 기록되지 않는다).
- **usable 검증과 최신 선택.** 검증일(`verified_on`)이 오늘 이전이고 90일 미만(정확히 90일이면 만료)인 검증만 쓴다. 한 날을 가진 usable 검증이 여럿이면 **`verified_on`이 가장 늦은 검증**이 정한다 — 나중의 대조가 앞의 대조를 대체하며, 앞의 것이 지금 데이터와 맞더라도 그렇다. 가장 늦은 `verified_on`을 공유하는 검증들의 해시가 서로 다르면 **충돌**이라 그 날을 닫고(`VERIFICATION_CONFLICT`), 같으면 문제없다. 오늘 usable한 검증이 하나도 없으면(만료, 미래 날짜) 시작이 거부되고, 실행 중이면 닫힌다.
- **기록 파일은 바뀌면 다시 읽는다**(재시작 없음): 파일의 device·inode·수정 시각·크기가 달라지면 새 파일을 읽고 전부 검증한다. 도구는 새 파일을 임시 파일에 써서 이름을 바꾸므로(원자적 교체) 서버는 이전 파일 또는 새 파일 하나만 본다. 한 요청은 처음에 읽은 **하나의 버전**으로 끝까지 판정한다. 새 파일이 잘못되면 닫는다(`RECORD_UNUSABLE`, 파일 버전마다 한 번 로그) — 이전 버전으로 되돌아가지 않는다. 시작할 때는 읽을 수 없거나 형식이 틀렸거나 오늘 usable한 검증이 없거나 다른 학교의 기록이면 시작을 거부한다.
- 닫힌 길의 응답: 검증되지 않은 학급 → 학급 전용 고정 안내문, 검증되지 않은 날짜(수집 기간 밖 포함) → 날짜 전용 고정 안내문, 검증한 뒤 바뀌었거나 더 이상 확인되지 않는 날 → 변경 전용 고정 안내문(모두 `INSUFFICIENT_EVIDENCE`, 모델도 NEIS도 부르지 않음, 질문의 학년·반·날짜를 되풀이하지 않음). 기록이 없거나 깨졌거나 만료되었거나 충돌하면 §5.4.3의 안내문이다.
- **기록은 `scripts/timetable_compare.py`가 만든다.** 공식 시간표 CSV(`date,grade,class,kind,period,subject`, `kind`는 `LESSON`/`NO_LESSON`)를 스냅샷과 학급·날짜·교시 단위로 비교하고, 모든 차이를 `mismatch_id`와 함께 보고한다. 설명된 차이도 자동 승인되지 않는다: 설명 파일의 행(`mismatch_id,reason,approved_by,approved_on`)은 승인자 중 한 명이 적어야 하고 운영자가 검토한 건수(`--confirm-explained N`)를 말해야 하며, 현재 차이에 대응하지 않는 설명(데이터가 바뀜)은 오류다. NEIS가 답할 수 없는 날(미등록, 기간 밖, 없는 학급)은 설명할 수 없다. 설명되지 않은 차이가 있으면 기록을 만들지 않는다. 절차는 `docs/verification/neis/timetable-comparison.md`.
- **한계.** 이 기록은 사람이 쓴 파일이지 서명이 아니다. 기록이 가리키는 증거 보고서와 공식 파일은 서버가 확인하지 않는다. 도구는 공식 파일이 **정말 학교의 공식 시간표인지**를 알 수 없고, 사람이 그렇다고 주장한 파일을 NEIS와 비교하고 승인자·출처 없이는 기록하지 않을 뿐이다. 이 장치는 플래그 하나로 검증되지 않은 시간표를 내보내는 일을 막을 뿐, 대조 자체의 정확성을 보증하지 않는다.

#### 응답

기존 `STRUCTURED_ANSWER`(§5.4)를 그대로 쓴다. 새 `result_type`도 새 status code · error code도 없다. `source`에는 `cross_check`가 **없다**: 이 응답은 공식 시간표와 대조하지 않는다.

<!-- timetable-contract-example: timetable-ok-day -->
```json
{
  "schema_version": 1,
  "kind": "TIMETABLE",
  "status": "OK",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 고등학교 시간표",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-11-10T21:00:00Z",
  "freshness": "FRESH",
  "query": {
    "class_name": "1",
    "from": "2026-11-11",
    "grade": 2,
    "period": null,
    "to": "2026-11-11"
  },
  "data": {
    "class": {
      "class_name": "1",
      "grade": 2
    },
    "days": [
      {
        "date": "2026-11-11",
        "entries": [
          {
            "period": 1,
            "subject": "[보강]수학"
          },
          {
            "period": 2,
            "subject": "수학"
          },
          {
            "period": 3,
            "subject": "* 프로그래밍 응용"
          }
        ],
        "status": "OK"
      }
    ],
    "registered_through": "2026-12-05",
    "window": {
      "from": "2026-11-04",
      "to": "2026-12-16"
    }
  }
}
```

#### 이 계약이 전달하는 것과 전달하지 못하는 것

```
NEIS 값 그대로      entries[].subject는 NEIS가 준 문자열이다 — `[보강]`, `* ` 접두, 행사 이름, 휴업·공휴일 이름도 해석하거나 바꾸지 않는다.
                   공백도 다듬지 않는다. 비어 있거나 500 code point를 넘으면 응답을 만들지 않는다(System Failure)
HOLIDAY 없음        v1에는 휴업·공휴일을 나타내는 status가 없다. 휴업일인지 과목인지 가려내는 검토된 목록이 없기 때문이다.
                   그래서 `추석` · `토요휴업일` · `대체공휴일` 같은 이름은 **일반 과목처럼** entries[].subject로 나온다.
                   client와 사용자는 이를 수업으로 읽을 수 있다 — answer 본문은 항목이 있는 모든 응답에 이 사실을 한 줄로 밝힌다
```

<!-- timetable-contract-example: timetable-ok-day-off-name-as-subject -->
```json
{
  "schema_version": 1,
  "kind": "TIMETABLE",
  "status": "OK",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 고등학교 시간표",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-11-10T21:00:00Z",
  "freshness": "FRESH",
  "query": {
    "class_name": "1",
    "from": "2026-11-14",
    "grade": 2,
    "period": null,
    "to": "2026-11-14"
  },
  "data": {
    "class": {
      "class_name": "1",
      "grade": 2
    },
    "days": [
      {
        "date": "2026-11-14",
        "entries": [
          {
            "period": 1,
            "subject": "토요휴업일"
          },
          {
            "period": 2,
            "subject": "토요휴업일"
          },
          {
            "period": 3,
            "subject": "토요휴업일"
          }
        ],
        "status": "OK"
      }
    ],
    "registered_through": "2026-12-05",
    "window": {
      "from": "2026-11-04",
      "to": "2026-12-16"
    }
  }
}
```

```
registered_through  스냅샷에 들어 있는 **레코드 중 가장 늦은 날짜**다. NEIS가 그 날짜까지 게시를 마쳤다는 확인이 아니고, 학교의 게시 완료일도 아니다.
                   NEIS는 그런 값을 주지 않는다. 이 날짜를 경계로 `NO_DATA`와 `NOT_YET_PUBLISHED`가 갈린다
이상 행의 영향      다른 행들보다 훨씬 먼 날짜의 이상 행 하나가 있으면 `registered_through`가 앞으로 밀리고, 그 사이의 빈 날이
                   `NOT_YET_PUBLISHED`(아직 모른다)가 아니라 `NO_DATA`(없다)로 나온다. 조회는 그런 행을 가려내지 못한다
```

#### `structured` 필드

```
kind            "TIMETABLE"
status          OK | NO_DATA | NOT_YET_PUBLISHED | OUT_OF_WINDOW | CLASS_NOT_FOUND
source          kind "NEIS_OPENAPI", name "NEIS 교육정보 개방 포털 고등학교 시간표", organization 설정의 학교 이름. cross_check 없음
as_of           마지막 **성공** 수집 시각(UTC, Z)
freshness       FRESH | STALE_WARNING (24시간 초과). 72시간을 넘으면 상태가 아니라 System Failure다

query           { "from": YYYY-MM-DD, "to": YYYY-MM-DD, "grade": 1|2|3, "class_name": string, "period": integer | null }
                모두 필수. 범위는 31일 이하. class_name은 질문의 `N반`(공백 정규화) 그대로이고, period는 질문에 `N교시`가 있을 때만(0~9)

data            { "window": { "from", "to" }, "registered_through": YYYY-MM-DD | null, ... }
 ├─ window              이 스냅샷이 다루는 기간(오늘 −7일 ~ +35일로 수집). 필수
 ├─ registered_through  위 설명. 레코드가 하나도 없으면 null. 필수
 ├─ class               { "grade", "class_name" } — NEIS에 저장된 학급 표기. CLASS_NOT_FOUND이면 없음
 ├─ days                질문 범위의 **모든 날**을 날짜 오름차순으로 한 번씩. CLASS_NOT_FOUND이면 없음
 │   ├─ date            YYYY-MM-DD
 │   ├─ status          OK | NO_DATA | NOT_YET_PUBLISHED | OUT_OF_WINDOW
 │   └─ entries         [ { "period": integer, "subject": string } ] — OK인 날에만. 교시 순. 같은 교시의 여러 항목을 모두 싣는다
 ├─ known_classes       [ { "grade", "class_name" } ] — CLASS_NOT_FOUND에만. 스냅샷에 있는 학급(100개 이하)
 └─ ambiguous_class_names  [string] — CLASS_NOT_FOUND이고 같은 번호의 표기가 둘 이상(`1`과 `01`)이라 하나를 고를 수 없을 때만
```

날의 `status`(스냅샷에 대한 진술이며 학교에 대한 진술이 아니다 — 시계가 정하지 않는다):

```
OK                  그 학급의 항목이 있다(교시를 물었다면 그 교시의 항목이 있다)
NO_DATA             그 학급의 항목이 없다. 그 날짜 이후에 등록된 날이 스냅샷에 있다. 이유(일요일, 휴업, 누락)는 말하지 않는다.
                    교시를 물었는데 그 날의 다른 교시만 있는 경우도 NO_DATA다
NOT_YET_PUBLISHED   항목이 없고, 스냅샷의 `registered_through`보다 뒤이거나 스냅샷에 항목이 전혀 없다. 수업이 없다는 뜻이 아니다
OUT_OF_WINDOW       스냅샷이 수집한 기간 밖이다. 없는 것이 아니라 모르는 것이다
```

전체 `status`: 하루라도 `OK`면 `OK`. 아니면 `NOT_YET_PUBLISHED` > `OUT_OF_WINDOW` > `NO_DATA`(모른다는 사실이 없다는 사실보다 우선). `CLASS_NOT_FOUND`는 스냅샷에 항목이 있는데 그 학년·반이 없을 때이며, 날 판정보다 먼저 가려진다(항목이 전혀 없는 스냅샷은 이를 말할 수 없으므로 `NOT_YET_PUBLISHED`다). `"1"`과 `"01"`이 함께 있으면 질문 `"001"` 같은 숫자 표기는 어느 쪽에도 합치지 않는다.

<!-- timetable-contract-example: timetable-no-data -->
```json
{
  "schema_version": 1,
  "kind": "TIMETABLE",
  "status": "NO_DATA",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 고등학교 시간표",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-11-10T21:00:00Z",
  "freshness": "FRESH",
  "query": {
    "class_name": "1",
    "from": "2026-11-10",
    "grade": 2,
    "period": null,
    "to": "2026-11-10"
  },
  "data": {
    "class": {
      "class_name": "1",
      "grade": 2
    },
    "days": [
      {
        "date": "2026-11-10",
        "status": "NO_DATA"
      }
    ],
    "registered_through": "2026-12-05",
    "window": {
      "from": "2026-11-04",
      "to": "2026-12-16"
    }
  }
}
```

<!-- timetable-contract-example: timetable-class-not-found -->
```json
{
  "schema_version": 1,
  "kind": "TIMETABLE",
  "status": "CLASS_NOT_FOUND",
  "source": {
    "kind": "NEIS_OPENAPI",
    "name": "NEIS 교육정보 개방 포털 고등학교 시간표",
    "organization": "대덕소프트웨어마이스터고등학교"
  },
  "as_of": "2026-11-10T21:00:00Z",
  "freshness": "FRESH",
  "query": {
    "class_name": "9",
    "from": "2026-11-11",
    "grade": 2,
    "period": null,
    "to": "2026-11-11"
  },
  "data": {
    "known_classes": [
      {
        "class_name": "1",
        "grade": 2
      },
      {
        "class_name": "2",
        "grade": 2
      },
      {
        "class_name": "1",
        "grade": 3
      }
    ],
    "registered_through": "2026-12-05",
    "window": {
      "from": "2026-11-04",
      "to": "2026-12-16"
    }
  }
}
```

#### 상태 구분

| 상황 | 결과 |
|---|---|
| 검증된 날이 검증된 대로다 — 항목이 있다(`OK`), 또는 수업 없음으로 검증되었고 NEIS에도 행이 없다(`NO_DATA`) | 200 `STRUCTURED_ANSWER` (위 status). 아직 등록되지 않았거나 · 기간 밖이거나 · 그런 학급이 없는 날(`NOT_YET_PUBLISHED` · `OUT_OF_WINDOW` · `CLASS_NOT_FOUND`)은 검증될 수 없어 이 서비스에서는 나가지 않는다 |
| 24~72시간 경과 | 200 + `freshness: STALE_WARNING` + 본문 경고 |
| 72시간 초과, 스냅샷 없음·손상, 수집 시각이 60초 넘게 미래 | **500 `INTERNAL_ERROR`**(turn FAILED). 안내문이나 `INSUFFICIENT_EVIDENCE`로 바꾸지 않는다(System-Architecture §31) |
| 계약이 담지 못하는 값(빈 · 긴 `subject`, 항목 300개 초과, 범위 31일 초과) | **500** — 자르지 않는다 |
| 읽을 수 없는 질문(아래) | 200 `INSUFFICIENT_EVIDENCE`, 사유별 고정 안내문 |
| 질문한 학급이 usable 검증 어디에도 없다 | 200 `INSUFFICIENT_EVIDENCE`, **학급 전용 고정 안내문**("이 학급의 시간표는 아직 학교 공식 시간표와 대조되지 않아…"). 스냅샷은 읽지 않으며 스냅샷 상태와 무관하다 |
| 학급은 검증됐지만 요청한 날이 검증된 적 없다(NEIS에 레코드가 없거나 수집 기간 밖인 날도 같다) | 200 `INSUFFICIENT_EVIDENCE`, **날짜 전용 고정 안내문**("요청하신 날짜의 시간표는 아직 … 대조되지 않아…") |
| 날이 검증된 뒤 NEIS가 가진 내용이 바뀌었거나 사라졌다(수집 기간이 지나감 포함) | 200 `INSUFFICIENT_EVIDENCE`, **변경 전용 고정 안내문**("… 대조한 뒤 NEIS의 내용이 바뀌어, 다시 확인되기 전까지…"). 다른 날과 스냅샷 전체의 변화는 영향이 없다 |
| 기록이 없거나 깨졌거나(`RECORD_UNUSABLE`) 만료되었거나 오늘 이후 날짜이거나 검증들이 충돌한다 | 200 `INSUFFICIENT_EVIDENCE`, §5.4.3의 고정 안내문. 서버 로그에 사유 코드만 남는다 |
| 검증된 학급인데 스냅샷이 없거나 손상되었거나 72시간을 넘었다 | **500** (위). 어느 안내문으로도 바꾸지 않는다 |
| 기능이 꺼져 있다 | 200 `INSUFFICIENT_EVIDENCE`, §5.4.3의 고정 안내문 |

#### 질문 연결

§5.4.3의 질문 분류(`TIMETABLE_LOOKUP`/`NOT_TIMETABLE`)는 **그대로**이고, 그 게이트를 통과한 질문만 읽는다. 급식 · 학사일정 라우터와 겹치지 않는다(§5.4.3). 읽는 것: 날짜(`오늘` · `내일` · `이번 주`(월~일) · `YYYY-MM-DD` · `M월 D일`, 정확히 하나), 학년(`N학년`, 1~3), 반(`N반`), 선택으로 교시(`N교시`, 0~9). 질문만 보며 이전 대화는 보지 않는다.

- 읽지 못하면 검색 없이 **사유별 고정 안내문**(`INSUFFICIENT_EVIDENCE`, `citations = []`, `structured` 없음)으로 답한다: 읽지 않는 날짜 표현(어제 · 다음 주 · 요일 · 부터 …), 날짜 둘, 존재하지 않는 날짜, 날짜 없음, 학년 또는 반 없음, 4학년, 학년·반·교시 둘, 0반, 범위 밖의 교시. 안내문은 질문의 어떤 부분도 되풀이하지 않는다.
- 요청 처리 중에 NEIS를 호출하지 않는다 — 스냅샷 파일만 읽는다. 요청마다 한 번 읽으며 메모리 캐시가 없다.
- 후속 질문("내일은?")과 시간표 단어가 없는 질문은 인식하지 않는다(§5.4.3).

#### `answer` 본문

결정적이며 모델이 쓰지 않는다. 날짜 표현 + `N학년 M반` 머리말 → 교시별 줄(같은 교시에 여러 건이면 `/`로 나열하고 건수를 밝힌다) → 고정 문장(NEIS에 등록된 정보를 그대로 보여 드린 것이며 이 답변을 공식 시간표와 대조한 것이 아니다) → 항목이 있으면 이름·표기 한계 문장(휴업일 · 공휴일 · 행사의 이름이 수업처럼 들어 있을 수 있고 `[보강]` · `*` 표기도 NEIS 그대로) → 경고(STALE_WARNING) → 출처와 마지막 확인 시각(KST) 한 줄. 문구는 계약이 아니다(§5.4.1과 같다).

#### Frontend 상태

프런트엔드는 알 수 없는 `kind`를 "출처만 있는 `OTHER`"로 읽고 `answer` 본문을 보여 준다. 시간표의 모든 정보가 본문에 있으므로 프런트엔드 변경 없이 동작한다. 시간표 격자 표시와 프런트엔드 계약 테스트(이 파일 묶음의 사본과 해시 고정)는 **프런트엔드 후속 작업**이며, 활성화의 선행 조건이 아니다. 이 저장소는 프런트엔드를 변경하지 않았다.

#### 예시 파일 묶음

`docs/product/contracts/structured-timetable-v1/` — 실제 시간표 경로(NEIS 형태의 합성 행 → 스냅샷 → 조회 → 투영 → API mapper)가 만든 출력이며 `tests_app/test_structured_timetable_contract.py`가 파일과 시나리오의 일치, 독립 검사기(`tests_app/structured_timetable_reference.py`) 통과, 묶음 해시를 고정한다. 내용은 합성이며 실제 시간표가 아니다.

```
묶음 SHA-256   ecfed5b8f9570588356de034f9b954c1448e1e89b4fd57a171a6c90b89f0f0c9
timetable-ok-day · timetable-ok-week-with-quiet-days · timetable-ok-period-filter · timetable-ok-same-period-multiple
timetable-ok-day-off-name-as-subject · timetable-ok-stale · timetable-ok-partly-not-yet-published · timetable-ok-partly-outside-window
timetable-no-data · timetable-no-data-at-that-period · timetable-not-yet-published · timetable-out-of-window
timetable-class-not-found · timetable-class-not-found-ambiguous
```

#### 이 계약이 아직 정하지 않는 것

```
휴업·공휴일 status          없음(HOLIDAY 제외). 검토된 목록이 생기면 새 값으로 추가한다
`[보강]` · `* ` 접두의 뜻    미확인. NEIS 값 그대로 전달한다
공식 시간표와의 응답별 대조  하지 않는다. 대조는 검증 기록(사람이 한 비교)뿐이다
학과                       싣지 않는다(학급에서 정해지며 질문에 필요하지 않다)
요일 · 어제 · 다음 주       v1.1
```

## 5.5 응답에 없는 것

chat 응답은 message 식별자, 처리 시간, retrieval trace, evidence 개수를 싣지 않는다. 관측 정보는 §27 Observability Projection이 다루며, 외부 응답의 역할이 아니다.

---

# 6. External Citation Schema v1.1

System-Architecture §26은 내부 `AIExecutionResult`를 외부 표시용으로 비정규화하는 **API Response Mapper 경계**와, `evidence_id`를 외부에 노출하지 않는 원칙을 소유한다. **구체 필드 집합은 이 절이 소유한다.**

기능 명세서 F-008이 "Citation에 최종적으로 노출할 metadata 필드는 데이터 명세에서 결정한다"고 남겨둔 Open Decision은 이 절로 닫힌다.

## 6.1 필드

```
CitationResponse
├─ title        string        문서 제목
├─ source_name  string        원본 출처 이름. 첨부파일 record면 그 표시 이름, 게시글·정적 웹페이지 본문 snapshot(`source_attachment_name: null`)이면 공식 게시글·페이지 제목
├─ source_type  string        corpus source_type 값 (corpus-manifest-spec 소유)
├─ source_uri   string | null 원본 위치. 확인된 값이 없으면 null
├─ location     object | null 원본 문서 내부 위치. 아래 6.2
└─ excerpt      string        인용된 evidence의 source-derived text. 아래 6.4
```

v1 → v1.1 (2026-09-29): `excerpt` 추가. 필드 추가이며 기존 필드의 의미는 바뀌지 않았다.

**순서 — presentation order.** `citations` 배열의 순서는 표시 순서다.

```
- 한 응답 안에서 결정적이며, 같은 답변을 §4.8로 다시 조회해도 같은 순서다
- client는 index + 1을 표시 번호로 쓸 수 있다
- 관련도 · 중요도 순위를 약속하지 않는다
- 같은 질문을 다시 보냈을 때 같은 순서가 나온다는 것은 약속하지 않는다
  (새 실행은 새 retrieval이다)
- 같은 문서의 서로 다른 위치가 별도 citation으로 여러 번 나올 수 있다
  — client는 title의 유일성을 가정하지 않는다
```

명시적 citation 식별자는 두지 않는다. 그것을 참조하는 marker가 answer에 없으므로 index와 같은 값을 한 번 더 싣는 것에 불과하다.

`source_uri`

```
string   원본을 얻은 공식 위치. 게시글 URL일 수도, 파일 URL일 수도 있다
null     확인된 원본 위치가 없다. Document API(§4.4)로 등록한 문서는 항상 null
```

null은 오류가 아니다 — link 없는 citation으로 표시한다. client는 `title` · `source_name`에서 URL을 만들어내지 않는다. 게시글일 수 있으므로 "다운로드"를 약속하지 않는다.

`source_type`은 문자열로 통과시킨다. corpus `source_type` enum은 `corpus-manifest-spec.md`가 소유하므로 이 문서가 다시 선언하지 않는다. 이 enum에는 corpus 전용인 `TXT`(공식 게시글 또는 공식 정적 웹페이지 본문의 평문 snapshot)가 포함된다. TXT 문서가 서빙되면 citation은 JSON 구조를 바꾸지 않고 `source_type: "TXT"`, `location: null`을 낸다(§6.2). **업로드 허용 형식은 이 enum과 다르다**: §4.4가 정한 PDF/HWP뿐이며 TXT 업로드는 415다. corpus 멤버십과 업로드 지원은 별개다.

`source_name`은 항상 비어 있지 않은 문자열이다. 첨부파일이 있는 문서는 그 표시 이름이고, 게시글·정적 웹페이지 본문 snapshot은 공식 게시글·페이지 제목이다(corpus-manifest-spec §4.1에서 `source_attachment_name`이 `null`). 생성한 파일명을 첨부파일명처럼 내보내지 않는다.

## 6.2 `location`

PDF

```json
{ "type": "page", "page": 2 }
```

`page`는 1부터 시작하는 **실제 물리 페이지**, 즉 파일 안에서의 페이지 순번이다. 문서에 인쇄된 쪽 번호와 다를 수 있다. chunk는 page 경계를 넘지 않으므로 citation 하나는 page 하나를 가리킨다.

HWP / HWPX / TXT

```json
null
```

HWP는 물리 페이지가 관측되지 않는다(§24, m2-service-baseline §5). 내부 표현은 `BodyText/Section{n}` stream이지만, 이는 parser의 저장 구조 식별자이므로 **외부에 노출하지 않는다.** 추정한 페이지 번호를 만들어 넣지도 않는다.

HWPX도 같다. 패키지에 물리 페이지가 저장되지 않으므로 `page`는 `null`이다. 내부 표현은 `Contents/section{n}.xml` entry의 `SectionLocation`이며 외부에 노출하지 않는다. 이는 [ADR-012](../adr/ADR-012-hwpx-parser.md) §3.4의 결정이다(이전에는 HWPX location이 미결정이어서 거부했다).

TXT도 같다. 평문에는 페이지가 없으므로 `page`는 `null`이고, 내부 표현인 `SectionLocation(section=0, stream="text")`는 외부에 노출하지 않는다. TXT는 corpus 부트스트랩으로만 들어오며 업로드는 받지 않는다([ADR-013](../adr/ADR-013-txt-source-type-and-parser.md) §3.4, §3.8).

HTML

Phase 1에서 **결정하지 않는다.** 현재 어떤 parser도 이 형식을 지원하지 않아 관측된 anchor가 없으며, anchor가 없는 상태에서 location 구조를 만드는 것은 §24가 금지한 추정이다.

미결정 상태의 location은 **거부한다** — `null`로 내보내지 않는다. 거부는 결과를 저장하기 전에 일어난다(§4.3). `null`은 "외부 위치를 알 수 없다"는 주장이고(HWP·HWPX가 그 경우다), 미결정은 "외부 표현을 아직 정하지 않았다"이다. 두 가지는 다른 사실이며, 후자를 전자로 발행하면 결정되지 않은 것이 결정된 것처럼 계약에 실린다.

`location.type`은 discriminator다. client는 모르는 `type`을 만나면 위치 표시만 생략하고 citation은 표시한다.

## 6.3 노출하지 않는 것

```
evidence_id        execution-scoped 내부 ID (§23, §26)
chunk_id           내부 영속 식별자
document_id        Citation에는 노출하지 않는다 (§4.5 Document 조회에서만 노출)
retrieval score    후보 간 비교 불가 (retrieval-benchmark-plan §4)
rank / ranking state
char span          내부 위치 표현
chunk 경계 / chunk 내부 표현
parser section / stream 식별자
```

v1은 "chunk content(근거 원문)"를 이 목록에 두었다. v1.1은 사용자가 근거를 확인할 수 있도록 인용된 evidence의 텍스트를 `excerpt`(§6.4)로 노출한다. 여전히 노출하지 않는 것은 chunk의 **내부 표현** — 경계, offset, 식별자 — 이며, `excerpt`는 그것들을 계약으로 만들지 않는다.

이 목록은 "응답에서 지운다"가 아니라 **`CitationResponse` 타입에 애초에 존재하지 않는다**는 의미다.

`document_id`는 이제 Document API(§4.4, §4.5)의 식별자로 외부 계약이다. 그러나 Citation에는 여전히 싣지 않는다. Citation에 추가하는 것은 External Citation Schema의 변경이며, 필요해지면 Citation schema 개정으로 별도로 결정한다(§10 A3).

## 6.4 `excerpt`

```
excerpt   string. 비어 있지 않다
```

**의미.** 답변의 근거로 인용된 evidence chunk의 source-derived text다.

```
- parser 출력에서 온 원문이다. 모델이 만든 요약이 아니다
- 인용된 evidence 전체다. API는 evidence를 잘라서 보내지 않는다
- 모델이 그 evidence 안에서 실제로 사용한 문장 · 구간을 뜻하지 않는다.
  시스템은 evidence 내부의 사용 구간을 기록하지 않는다(System-Architecture §25, chunk-level citation)
- plain text다. markup이 아니며 client는 HTML로 해석하지 않는다
- parser 출력이므로 PDF layout 순서, 표 평탄화 같은 추출 artifact를 포함할 수 있다
```

**정규화.** 연속된 Unicode 공백(줄바꿈 · 탭 포함)을 공백 1개로 접고 앞뒤 공백을 제거한다. 그 밖의 문자는 바꾸지 않는다. 공백만으로 이루어진 evidence는 citation에 도달하지 않으므로 결과는 비어 있지 않다.

**상한.**

```
EXCERPT_MAX   800 code points — v1 provisional bound
invariant     C0_CHUNK_SIZE ≤ EXCERPT_MAX (test로 검증)
              → 현재 C0에서 인용 evidence는 상한 때문에 잘리지 않는다
상한 초과      잘라서 내보내지 않는다. 결과를 저장하기 전에 거부하며 INTERNAL_ERROR (500)다 (§4.3)
의미          현재 C0 chunk 최대 길이와 연결된 상한이다. 영구적인 API 의미가 아니다
```

client가 excerpt를 짧게 보여주고 더보기 / 접기를 제공하는 것은 표시 문제다. API가 evidence를 잘라서 보내는 것과 구분한다.

excerpt는 로그에 남기지 않는다(NFR-S05). 재검토 조건은 §10 A9.

## 6.5 live 응답과 Message 목록

Chat 응답(§4.3)의 citation과, 같은 답변을 Message 목록(§4.8)으로 조회했을 때의 citation은 **같은 값**이다. 둘 다 Assistant Message와 함께 저장된 `AssistantResult` 하나를 같은 mapping으로 표현한 것이다(System-Architecture §26). 이후 retrieval 구성, index, embedding, excerpt 규칙이 바뀌어도 이미 저장된 답변의 citation 의미는 바뀌지 않는다.

---

# 7. Error Contract

## 7.1 Envelope

모든 외부 API 오류는 동일한 envelope을 사용한다. 라우팅 단계의 오류도 예외가 아니다.

```json
{
  "error": {
    "code": "CONVERSATION_NOT_FOUND",
    "message": "Conversation을 찾을 수 없습니다.",
    "request_id": "req_..."
  }
}
```

## 7.2 Phase 1 error code

```
INVALID_REQUEST          400
ADMIN_AUTHENTICATION_REQUIRED    401
RATE_LIMIT_EXCEEDED       429
CONVERSATION_NOT_FOUND   404
CONVERSATION_FORBIDDEN   403
TURN_IN_PROGRESS         409
TURN_ID_CONFLICT         409
DOCUMENT_NOT_FOUND       404
DOCUMENT_ALREADY_EXISTS  409
UNSUPPORTED_MEDIA_TYPE   415
UPLOAD_TOO_LARGE         413
NOT_FOUND                404
METHOD_NOT_ALLOWED       405
ADMIN_AUTHENTICATION_UNAVAILABLE 503
BUDGET_BLOCKED           503
INTERNAL_ERROR           500
```

의미 구분

```
ADMIN_AUTHENTICATION_REQUIRED
    ADR-005의 ADMIN_ONLY endpoint에 administrator bearer credential이 없거나,
    형식이 잘못됐거나, 값이 일치하지 않는 경우. 세 경우는 구분하지 않는다

ADMIN_AUTHENTICATION_UNAVAILABLE
    ADMIN_ONLY protection에 필요한 server-side credential configuration이 없어
    application이 요청을 안전하게 처리할 수 없는 경우. production에서는 ADR-007에
    따라 preflight와 startup에서 먼저 거부하므로 정상 기동한 Pilot에서 발생하지 않는다

BUDGET_BLOCKED
    월간 LLM 예산 가드(ADR-023)가 유료 모델 호출 하나를 호출 전에 거부한 경우. 한도 소진 · 가격이나
    안전 가정을 확인할 수 없음 · 가드가 자기 기록을 남기지 못함 등이 모두 같은 코드와 같은
    문구로 나간다. 사유는 구분해 내보내지 않는다(§7.5). OpenAI 제공자 자신의 429는 이 코드가
    아니다 — 제공자 실패는 INTERNAL_ERROR(500)다

RATE_LIMIT_EXCEEDED
    ADR-008의 global PUBLIC_STUDENT request budget을 현재 window에서 모두 사용한 경우

UPLOAD_TOO_LARGE
    Document multipart의 uploaded file content가 10,485,760 bytes를 초과한 경우

CONVERSATION_NOT_FOUND
    유효한 Conversation endpoint에서 지정한 conversation_id가 존재하지 않는 경우

DOCUMENT_NOT_FOUND
    유효한 Document endpoint에서 지정한 document_id가 등록된 문서가 아닌 경우

TURN_IN_PROGRESS
    Chat에서 같은 conversation의 같은 turn_id가 아직 처리 중인 경우 (§4.3.1)

TURN_ID_CONFLICT
    Chat에서 turn_id가 같은 conversation의 다른 query에 이미 쓰인 경우 (§4.3.1)

DOCUMENT_ALREADY_EXISTS
    같은 content hash(SHA-256)의 문서가 이미 등록된 경우

UNSUPPORTED_MEDIA_TYPE
    업로드한 파일의 bytes가 지원 형식(PDF, HWP)이 아닌 경우

NOT_FOUND
    등록되지 않은 HTTP route에 접근한 경우

METHOD_NOT_ALLOWED
    존재하는 route에 허용되지 않은 HTTP method를 사용한 경우
```

`ADMIN_AUTHENTICATION_REQUIRED` 응답은
`WWW-Authenticate: Bearer` header를 포함한다. Missing, malformed와 incorrect
credential은 모두 동일한 401 code와 고정 message를 사용하며 403으로 구분하지 않는다.
현재 shared-secret mechanism은 credential possession 자체가 `ADMIN_ONLY` capability이고
그 뒤에 별도 role authorization 단계가 없기 때문이다. Presented credential,
server secret과 configuration variable name은 response에 노출하지 않는다.

`ADMIN_AUTHENTICATION_UNAVAILABLE`은 503이며 `WWW-Authenticate`를 포함하지 않는다.
이는 caller credential 실패가 아니라 server configuration failure다. Secret 부재를
protection disable로 해석하거나 anonymous request를 handler로 통과시키지 않는다.

`BUDGET_BLOCKED`는 503이고 message는 `현재 AI 답변을 제공할 수 없습니다. 잠시 후 다시 시도해 주세요.`로
고정한다. `Retry-After`를 포함하지 않는다 — 언제 풀리는지는 이 서비스가 약속하지 않는다(월이 바뀌거나
운영자가 조치해야 풀릴 수 있다). 남은 예산 · 한도 · 사유 · 모델 이름을 노출하지 않는다. 이 오류는
**모델을 호출해야 하는 경우에만** 나온다: 근거가 없어 모델 없이 나가는 `INSUFFICIENT_EVIDENCE`, 이미
완료된 turn의 재전송, `/health`, Document API, Conversation 조회 · 삭제는 예산이 소진된 뒤에도 평소처럼
응답한다. turn은 다른 AI 실행 실패와 같이 `FAILED`로 남고(질문은 남고 답은 저장되지 않는다, §33) 같은
`turn_id`와 같은 query로 다시 보낼 수 있다.

`RATE_LIMIT_EXCEEDED`는 429이며 현재 global window가 끝날 때까지 남은 초를 올림한
양의 정수 `Retry-After` header를 포함한다. 이는 per-user quota가 아니다.

`UPLOAD_TOO_LARGE`는 413이고 message는 `업로드 파일 크기는 10 MiB 이하여야 합니다.`로
고정한다. 관측한 실제 크기, configured limit이나 multipart 내부 상태를 노출하지 않는다.

**consumer가 구분해야 하는 의미.** client는 HTTP status가 아니라 `code`로 분기한다. `message`는 표시용 고정 문구이며 분기 근거가 아니다. 아래는 계약상의 의미이며, 이를 어떻게 표시할지는 이 문서가 정하지 않는다.

```
INVALID_REQUEST          요청 형식이 잘못되었다(빈 query, 1000 code points를 넘는 query,
                         X-Owner-Id 누락, 잘못된 body, NUL·lone surrogate 등).
                         같은 요청을 다시 보내도 결과는 같다
ADMIN_AUTHENTICATION_REQUIRED
                         ADMIN_ONLY capability에 필요한 bearer credential이 검증되지 않았다.
                         올바른 administrator credential을 제공해야 한다
ADMIN_AUTHENTICATION_UNAVAILABLE
                         server의 admin protection 설정이 준비되지 않았다.
                         caller 재시도가 아니라 operator 조치가 필요하다
RATE_LIMIT_EXCEEDED      global Pilot request budget이 소진됐다.
                         Retry-After 이후 다시 시도할 수 있다
BUDGET_BLOCKED           서버가 이 질문에 필요한 유료 모델 호출을 할 수 없는 상태다(월간 예산 보호).
                         이 서버의 상태이지 요청의 잘못이 아니다. 같은 turn_id와 같은 query로
                         나중에 다시 보낼 수 있다. 언제 풀리는지는 알려주지 않는다
UPLOAD_TOO_LARGE         upload file이 Pilot limit을 넘었다. 더 작은 파일이 필요하다
CONVERSATION_NOT_FOUND   그 conversation이 없다. 삭제되었는지, 서버 재시작으로 사라졌는지
                         (현재 in-process 저장 — m2-service-baseline §2.8),
                         존재한 적이 없는지는 구분되지 않는다. 새 conversation이 필요하다
CONVERSATION_FORBIDDEN   존재하지만 이 X-Owner-Id partition의 것이 아니다.
                         같은 owner 값으로만 접근할 수 있다
TURN_IN_PROGRESS         같은 turn이 아직 처리 중이다. 아무것도 저장 · 실행되지 않았다.
                         잠시 후 같은 turn_id와 같은 query로 다시 보내면 완료된 답을 받는다
TURN_ID_CONFLICT         이 turn_id는 이 conversation에서 다른 질문에 이미 쓰였다.
                         아무것도 저장 · 실행되지 않았다. 새 질문에는 새 turn_id를 쓴다
NOT_FOUND / METHOD_NOT_ALLOWED
                         경로 / method가 계약에 없다. client의 호출이 잘못되었다
INTERNAL_ERROR           서버 처리 실패. 재시도할 수 있다. Chat을 재시도할 때는 **같은 turn_id와
                         같은 query**를 보낸다 — 저장된 질문을 재사용해 다시 실행하거나,
                         이미 완료되었다면 그 답을 돌려준다(§4.3.1). 새 turn_id로 보내면
                         재시도가 아니라 새 turn이며 질문이 하나 더 생긴다
```

`INSUFFICIENT_EVIDENCE`는 이 목록에 없다. 오류가 아니라 200 Chat 응답의 `result_type`이다(§5.2). 반대로 `INTERNAL_ERROR`를 "근거 없음"으로 표시하는 것은 §31이 금지하는 변환이다.

`TURN_IN_PROGRESS`와 `TURN_ID_CONFLICT`는 둘 다 409다. 요청이 turn의 현재 상태와 충돌한다는 뜻이며, 상태 충돌에 `DOCUMENT_ALREADY_EXISTS`가 이미 쓰는 status다. 422는 §7.4가 계약에서 제외했고, 5xx는 아무것도 실패하지 않았으므로 맞지 않다. 같은 status를 쓰되 code를 나누는 이유는 아래 404 두 code와 같다 — 하나는 "같은 turn_id로 나중에 다시", 다른 하나는 "새 turn_id로"라는 서로 다른 행동을 요구한다.

`CONVERSATION_NOT_FOUND`와 `NOT_FOUND`가 같은 404를 쓰면서도 분리되어 있는 이유는, 둘이 caller에게 서로 다른 행동을 요구하기 때문이다. 전자는 요청 대상이 없다는 뜻이고 후자는 요청 경로가 틀렸다는 뜻이다. 하나로 합치면 `conversation_id`가 없는 것인지 URL을 잘못 쓴 것인지 구분할 수 없다.

`NOT_FOUND`와 `METHOD_NOT_ALLOWED`는 **어떤 endpoint handler도 만들어내지 않는다.** 요청이 handler에 도달하기 전 routing 단계에서 나오므로 endpoint별 오류 목록에는 나타나지 않으며, 그래서 §4의 각 endpoint 설명이 아니라 여기에만 있다.

## 7.3 §31 taxonomy와의 관계

`code`는 §31의 세 분류를 **대체하지 않는다.** §31은 실행 결과를 Domain Result / Request Error / System Failure로 나누는 architecture boundary이고, `code`는 그 위에서 외부 caller가 다음 행동을 고를 수 있게 하는 transport-level 세분화다.

```
Request Error   → INVALID_REQUEST / CONVERSATION_NOT_FOUND / CONVERSATION_FORBIDDEN
                  TURN_IN_PROGRESS / TURN_ID_CONFLICT
                  DOCUMENT_NOT_FOUND / DOCUMENT_ALREADY_EXISTS / UNSUPPORTED_MEDIA_TYPE
                  NOT_FOUND / METHOD_NOT_ALLOWED / ADMIN_AUTHENTICATION_REQUIRED
                  RATE_LIMIT_EXCEEDED / UPLOAD_TOO_LARGE
System Failure  → INTERNAL_ERROR / ADMIN_AUTHENTICATION_UNAVAILABLE / BUDGET_BLOCKED
Domain Result   → error가 아니다. 200으로 나간다 (§5)
```

## 7.4 Validation error 정규화

FastAPI / Pydantic이 만들어내는 validation 실패는 외부 API에서 **400 `INVALID_REQUEST`로 정규화한다.** framework 기본값인 422를 그대로 내보내지 않는다.

이유: 잘못된 형식의 입력은 NFR-S01이 "핵심 처리 Pipeline 진입 전에 거부"하라고 요구하는 바로 그 대상이며, caller 입장에서 "요청이 잘못되었다"는 하나의 사실이다. 같은 사실이 framework가 잡았는지 application이 잡았는지에 따라 다른 status로 나가면 그것은 내부 구현을 외부 계약으로 흘리는 것이다.

생성되는 OpenAPI 문서(`/openapi.json`)에서도 422를 광고하지 않는다. framework가 자동으로 넣는 422 항목은 제거한다 — 서비스가 낼 수 없는 status를 기계가 읽는 계약에 남겨두면, 생성된 계약이 이 문서와 어긋난다.

## 7.5 응답 body에 노출하지 않는 것

NFR-U03 / NFR-O02 / NFR-S05에 따라 다음은 `message`를 포함한 응답 어디에도 나타나지 않는다.

```
SystemFailure의 내부 component 이름 (§32 failure attribution)
외부 provider의 오류 메시지 / status
stack trace
credential / secret
prompt 원문, evidence 원문, 검색 결과 내용
```

이 정보들은 구조화 로그에만 기록한다. 로그에서 사라지는 것이 아니라 응답에서 빠지는 것이다.

`INTERNAL_ERROR`의 `message`는 caller가 "실패했고, 재시도할 수 있다"를 판단할 수 있는 수준의 고정 문구다.

`BUDGET_BLOCKED`도 고정 문구이며, 거부 사유(한도 소진 · 가격 미등록 · 가정 미검증 · 가드 기록 실패 …)는
어떤 것도 body와 header에 나오지 않는다. 사유 코드는 구조화 로그(`budget blocked`, `budget blocked response`)에만
있고 코드 이름만 담는다(금액 · 질문 · 키 없음).

---

# 8. `/health`

```
GET /health
```

version prefix **밖에** 둔다. `/api/v1/health`로 옮기지 않는다.

`/api/v1`은 client가 소비하는 제품 계약이고 그 계약은 version으로 진화한다. `/health`는 프로세스가 살아 있는지를 배포·감시 도구가 묻는 operational endpoint이며, API 계약이 v2가 되었다고 해서 감시 대상 URL이 바뀌어야 할 이유가 없다. 두 가지는 수명이 다르므로 같은 prefix를 공유하지 않는다.

`/health`는 `X-Owner-Id`를 요구하지 않는다.

---

# 9. 이 문서가 결정하지 않는 것

```
student authentication / JWT / OAuth         후속 Phase
Document API 관리자 보호 mechanism              ADR-007 (Pilot shared bearer)
streaming 방식과 프로토콜 (SSE / WebSocket)   PRD §5.1
Document 목록 / 삭제 / 수정 API                후속
Document document_id의 Citation 노출           후속 (§6.3)
pagination                                   후속
Conversation updated_at / 최근 활동 순 정렬      후속 (§10 A10)
Conversation soft delete                     후속
사용자 지정 / 모델 생성 Conversation title       후속
inline citation marker / span / citation 식별자  후속 (§10 A8)
X-Owner-Id 형식 검증                           후속
답 없는 USER Message의 실패 / 처리 중 구분        System-Architecture §33 Open Decision
turn 상태 / turn_id의 Message 목록 노출          후속 (§4.3.1)
process 재시작을 넘는 turn idempotency           영속 저장소를 선택한 배포에서만 (ADR-016/017, §4.3.1). 기본 저장소는 아니다
POST /conversations 재전송의 중복 생성 방지       후속 (§10 A12)
HTML citation location                        §24 — 관측된 anchor 없음 (HWPX는 ADR-012로 결정)
generation abstention의 외부 표현             §30 / F-007 / F-008
F-003 Conversation Context 선택 전략          System-Architecture §42.2 (외부 계약 아님)
Relational Database 제품                      System-Architecture §42
Backend ↔ AI Network Protocol                System-Architecture §42
CORS 허용 origin (production 포함)            배포 설정 (§2.3, service baseline §2.14)
```

---

# 10. Revisit Triggers

```
A1. authentication이 도입되어 X-Owner-Id가 verified identity로 대체될 때 (§3.1, §7.2)
    — 다른 owner의 Conversation에 대한 403/404 구분(존재 여부 노출)을 함께 재검토한다
A2. Streaming 프로토콜이 확정되어 chat 응답 형태가 달라질 때 (PRD §5.1)
A3. Citation에서 문서로 이동해야 하는 caller가 생겨 Citation에 document_id가 필요할 때 (§6.3)
    — Document API는 생겼고 document_id는 그 view에서 노출된다. Citation은 바뀌지 않았다
A4. HTML parser가 생겨 location anchor가 관측될 때 (§6.2). HWPX는 ADR-012로 결정되었다
A5. §30 / F-007 / F-008이 generation abstention 표현을 확정할 때 (§5)
A6. API v2가 필요해질 때 — /api/v1은 그대로 두고 새 prefix를 추가한다
A7. Document API를 공개 배포할 때 — 관리자 인증 또는 네트워크 수준 보호가 먼저 필요하다 (§3.1). Public Student Pilot에서는 ADR-005가 Document API를 `ADMIN_ONLY`로 분류한다.
    — excerpt(§6.4)로 등록된 문서의 텍스트가 그대로 노출되므로 중요도가 더 높다
A8. inline citation marker — Generation Evaluation(F-012)이 선택된 generation 모델(Phase 3 포함)의
    marker 준수율과 citation 정확성을 평가할 수 있을 때. 채택 시 [n] = citations[n-1]로 정의한다 (§6.1)
A9. excerpt 상한 — chunking 설정이 바뀌어 C0_CHUNK_SIZE ≤ EXCERPT_MAX가 깨질 때,
    또는 Citation UI · source 특성 · 평가 결과가 다른 상한이나 발췌 방식을 요구할 때 (§6.4)
A10. updated_at / 최근 활동 순 정렬 — 실패한 turn을 "활동"으로 볼지가 §33 Message Status와 함께 정해질 때 (§4.6)
A11. Conversation 저장소가 영속 저장소로 바뀔 때 — turn 기록도 같은 저장소에 두고
     (conversation_id, turn_id) 유일성과 claim · 완료의 transaction을 그 저장소에서 보장한다 (§4.3.1).
     ADR-016 · ADR-017로 PostgreSQL 저장소와 재시작 뒤 PROCESSING 복구가 결정 · 구현되었고
     §4.3.1에 반영했다. 운영 환경에서의 활성화(ADR-016 A-6)는 아직 승인되지 않았다
A12. POST /conversations — 재전송이 빈 conversation을 하나 더 만든다. 영향이 관측되거나
     client가 생성 재시도를 필요로 할 때 같은 방식(client 식별자)의 적용을 결정한다
A13. query 길이 상한(1000 code points, §4.3) — 실제 사용 데이터가 생기거나, retrieval·generation
     경로가 바뀌어 일반 문자 query가 내부 모델 한도에 닿을 수 있게 될 때
```
