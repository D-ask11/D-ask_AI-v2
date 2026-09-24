# D-ask v2 Phase 1 — External API Specification

```
Status: DECIDED (M2-5, API Layer)
```

작성일: 2026-09-23
갱신일: 2026-09-24 (Conversation 목록 / 삭제 §4.6 / §4.7)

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
API Response Mapper 경계 원칙, evidence_id 비노출 원칙               System-Architecture §26
Observability projection                                            System-Architecture §27
GROUNDED_ANSWER 최소 citation cardinality                            System-Architecture §30
Message Persistence Rule                                            System-Architecture §33
Conversation ownership의 신뢰 수준                                   FR-C02 / NFR-S02
corpus source_type enum (PDF | HTML | HWP | HWPX)                    corpus-manifest-spec.md
Request ID 생성·전파 방식                                            NFR-O01
application이 현재 무엇을 baseline으로 쓰는지                         docs/m2-service-baseline.md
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

---

# 3. 공통 규약

## 3.1 `X-Owner-Id` (요청 header, 필수)

```
X-Owner-Id: owner_123
```

```
필수 여부   Conversation / Chat endpoint(§4.1–§4.3, §4.6, §4.7)에서 필수
            Document endpoint(§4.4, §4.5)는 사용하지 않는다
성격        caller가 제공하는 logical owner identifier
아닌 것     authentication token이 아니다
            verified identity가 아니다
용도        Conversation ownership isolation
```

Phase 1은 authentication을 구현하지 않는다(PRD, FR-C02 Phase 1 제약, NFR-S02). 따라서 `X-Owner-Id`의 위·변조 방지는 Phase 1 Acceptance Criteria가 아니며, 이 header는 **완전한 보안 경계가 아니다.**

NFR-S02가 요구하는 것은 "요청의 사용자 식별 정보와 Conversation의 `owner_id`가 일치하지 않는 경우 접근을 거부할 수 있어야 한다"이며, §4의 `CONVERSATION_FORBIDDEN`이 이를 충족한다.

**기록해 두는 결과 (Phase 1 accepted risk):** owner가 다른 요청에 404가 아니라 403을 돌려주므로, 소유자가 아닌 caller도 해당 `conversation_id`가 존재한다는 사실을 알 수 있다. 이는 NFR-S02가 Phase 1 ownership을 논리적 격리로 한정했기 때문에 허용되는 것이며, 인증이 도입되는 후속 Phase에서 재검토 대상이다(§10 A1).

적용 범위는 `conversation_id`를 path 또는 body로 받는 모든 Conversation endpoint — 조회(§4.2), Chat(§4.3), 삭제(§4.7) — 다. 목록(§4.6)은 요청한 owner의 Conversation만 돌려주므로 다른 owner의 Conversation 존재를 드러내지 않는다.

403과 404를 같은 응답으로 합치지 않는 이유: 두 code는 caller에게 다른 행동을 요구하며(§7.2), Phase 1의 `X-Owner-Id`는 검증된 identity가 아니므로 404로 합쳐도 실제 보안 경계가 생기지 않는다 — 임의의 caller가 다른 owner의 header 값을 그대로 보낼 수 있다. 존재 여부 은닉은 identity가 검증되는 시점(인증 도입, A1)에 함께 결정한다.

header가 누락되거나 비어 있으면 `INVALID_REQUEST`(400)다.

Document는 사용자별 소유 자원이 아니라 D-ask의 **공용 Knowledge Base 자원**이다. 따라서 Document endpoint에는 ownership 개념이 없고 `X-Owner-Id`를 받지 않는다. Document endpoint는 Knowledge Base를 관리하는 내부/관리용 API이며, Phase 1은 관리자 인증도 구현하지 않는다. **공개 배포 시에는 별도 보호가 필요하다**(§10 A7).

## 3.2 `X-Request-ID` (응답 header)

모든 응답에 서버가 생성한 상관관계 식별자가 실린다(NFR-O01). inbound `X-Request-ID`는 신뢰하지 않으며 id로 채택하지 않는다. 같은 값이 error envelope의 `request_id`로도 실린다.

## 3.3 Content-Type

request body가 있는 endpoint는 `application/json`을 요구한다. 예외는 Document 등록(`POST /api/v1/documents`) 하나이며, 파일 업로드를 위해 `multipart/form-data`를 사용한다(§4.4). 응답은 항상 `application/json`이다.

---

# 4. Endpoints

Phase 1 `/api/v1`에는 아래 7개만 존재한다.

```
POST   /api/v1/conversations
GET    /api/v1/conversations
GET    /api/v1/conversations/{conversation_id}
DELETE /api/v1/conversations/{conversation_id}
POST   /api/v1/chat
POST   /api/v1/documents
GET    /api/v1/documents/{document_id}
```

Message 목록, Document 목록 / 삭제 / 수정, pagination은 **Phase 1에 없다.** 없는 것은 미구현이 아니라 계약상 부재다.

Conversation 목록 / 삭제(§4.6 / §4.7)는 2026-09-24 M2 Conversation 완성 작업에서 추가되었다. 새 path를 만들지 않고 기존 Conversation resource path에 method를 더했으며, 새 error code도 만들지 않았다.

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
  "created_at": "2026-09-23T04:12:31.884210+00:00"
}
```

```
conversation_id   서버가 생성한다. caller가 지정할 수 없다 (NFR-S01)
created_at        RFC 3339 / ISO 8601, offset 포함. 서버는 UTC(`+00:00`)로 낸다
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
  "created_at": "2026-09-23T04:12:31.884210+00:00"
}
```

규칙

```
conversation이 존재하지 않음        CONVERSATION_NOT_FOUND (404)
X-Owner-Id가 소유자와 불일치        CONVERSATION_FORBIDDEN (403)
```

Message 목록은 이 endpoint의 범위가 아니다. 응답은 conversation 자체의 식별 정보만 담는다.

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
  "query": "생활관 귀사 시간이 언제야?"
}
```

`top_k`는 request 파라미터가 아니다. service `top_k`는 application 설정이 소유하며(F-006 Open Decision, m2-service-baseline §3), 외부 caller가 retrieval 폭을 지정하지 않는다.

처리 순서

```
1. conversation 존재 여부 확인
2. X-Owner-Id와 conversation owner 확인
3. Message 저장과 AI 실행          ← System-Architecture §33이 소유
4. 결과를 external API response로 mapping
5. response 반환
```

**3번의 내부 순서는 이 문서가 소유하지 않는다.** User/Assistant Message의 저장 시점과 실패 의미는 **System-Architecture §33 Message Persistence Rule**이 소유한다(Invariant 21 / 22). 여기에 옮겨 적지 않는다 — 규칙을 두 곳에 두면 한쪽이 조용히 낡는다.

이 문서가 기술하는 것은 caller가 관측하는 결과다.

```
GROUNDED_ANSWER          200
INSUFFICIENT_EVIDENCE    200   (오류가 아니다. §5.2)
AI 실행 System Failure    500   INTERNAL_ERROR
```

세 경우의 대화 기록이 각각 어떻게 남는지는 §33을 본다.

**4번 mapping은 3번의 전제 조건이 아니다.** §33의 sequence는 Assistant Message 저장을 `App-->>API: APIResponse`보다 앞에 두며, 저장 조건은 정상 `AIExecutionResult`의 존재다. mapping은 그 뒤에 오는 transport 단계다.

이 순서를 뒤집을 수도 없다. mapping은 API Layer의 책임이고(§26), Application이 "mapping이 성공했는가"를 알아야 저장할 수 있다면 §20의 의존 방향이 뒤집히며, §33의 규칙이 transport로 새어 나가 두 번째 transport가 그것을 다시 구현해야 한다.

관측되는 결과를 감추지 않고 적는다: mapping이 실패하면 caller는 `INTERNAL_ERROR`(500)를 받지만 Assistant Message는 이미 저장되어 있다. 현재 이 경로는 도달 불가능하다 — §6.2의 미결정 location type은 parser가 만들어낼 수 없다 — 그러나 location type이 추가되면 도달 가능해진다.

1·2번이 실패하면 Message는 저장되지 않고 AI pipeline도 실행되지 않는다.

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

HWPX, HTML, DOCX, TXT 및 그 밖의 형식은 `UNSUPPORTED_MEDIA_TYPE`(415)으로 거부한다. 형식은 **파일 bytes로 판정한다.** 파일 확장자나 part의 Content-Type은 caller가 보낸 값이므로 판정 근거가 아니다.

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
      "created_at": "2026-09-24T02:10:05.120334+00:00"
    },
    {
      "conversation_id": "conv_1f0c5b2e9a7d4c1e8b3a6f5d2c9e4b7a",
      "created_at": "2026-09-23T04:12:31.884210+00:00"
    }
  ]
}
```

규칙

```
범위       X-Owner-Id와 owner_id가 일치하는 Conversation만 (FR-C02)
           다른 owner의 Conversation은 존재 여부도 드러나지 않는다
항목       §4.2 응답과 같은 두 필드. owner_id / Message는 포함하지 않는다
순서       created_at 내림차순(최신 먼저), 같은 시각이면 conversation_id 오름차순
빈 결과    {"conversations": []} — 오류가 아니다
pagination 없음 (§9). 응답을 배열이 아니라 객체로 감싼 것은 이후 pagination 필드를
           추가해도 최상위 타입이 바뀌지 않게 하기 위해서다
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
삭제 범위    Conversation과 그 Message 전부. 영구 삭제이며 복구 API는 없다
삭제 이후    조회(§4.2) / Chat(§4.3) / 재삭제는 CONVERSATION_NOT_FOUND (404)
             목록(§4.6)에 나타나지 않는다
             이후 어떤 후속 질문의 Context에도 사용되지 않는다
진행 중 Chat  아래 "Chat과의 경합" 참조
```

**Chat과의 경합.** Chat(§4.3)과 삭제는 서로에 대해 원자적인 두 시점으로 순서가 정해진다.

```
Chat의 완료 시점   Assistant Message 저장 (System-Architecture §33의 저장 단계)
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
      }
    }
  ]
}
```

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
result_type      string   GROUNDED_ANSWER | INSUFFICIENT_EVIDENCE
citations        array    §6. GROUNDED_ANSWER는 1개 이상, INSUFFICIENT_EVIDENCE는 0개
```

`result_type`은 내부 도메인의 `ResponseResult.response_type`과 **이름이 다르다.** §26은 내부 정규화 모델과 외부 표시용 모델을 분리하며, 이름이 갈리는 지점이 바로 API Response Mapper가 존재하는 이유다. 내부 이름을 외부로 흘리지 않고, 외부 이름 때문에 내부를 고치지도 않는다.

`conversation_id`는 Application이 저장소에서 확인한 값이며 caller가 보낸 값을 그대로 되돌려주는 것이 아니다. 여러 턴을 동시에 보낸 caller가 요청 순서에 의존하지 않고 답변을 귀속시킬 수 있게 한다.

## 5.4 응답에 없는 것

chat 응답은 message 식별자, 처리 시간, retrieval trace, evidence 개수를 싣지 않는다. 관측 정보는 §27 Observability Projection이 다루며, 외부 응답의 역할이 아니다.

---

# 6. External Citation Schema v1

System-Architecture §26은 내부 `AIExecutionResult`를 외부 표시용으로 비정규화하는 **API Response Mapper 경계**와, `evidence_id`를 외부에 노출하지 않는 원칙을 소유한다. **구체 필드 집합은 이 절이 소유한다.**

기능 명세서 F-008이 "Citation에 최종적으로 노출할 metadata 필드는 데이터 명세에서 결정한다"고 남겨둔 Open Decision은 이 절로 닫힌다.

## 6.1 필드

```
CitationResponse
├─ title        string        문서 제목
├─ source_name  string        원본 출처 이름
├─ source_type  string        corpus source_type 값 (corpus-manifest-spec 소유)
├─ source_uri   string | null 원본 위치. 확인된 값이 없으면 null
└─ location     object | null 원본 문서 내부 위치. 아래 6.2
```

`source_type`은 문자열로 통과시킨다. `PDF | HTML | HWP | HWPX` enum은 `corpus-manifest-spec.md`가 소유하므로 이 문서가 다시 선언하지 않는다.

## 6.2 `location`

PDF

```json
{ "type": "page", "page": 2 }
```

`page`는 1부터 시작하는 **실제 물리 페이지**다.

HWP

```json
null
```

HWP는 물리 페이지가 관측되지 않는다(§24, m2-service-baseline §5). 내부 표현은 `BodyText/Section{n}` stream이지만, 이는 parser의 저장 구조 식별자이므로 **외부에 노출하지 않는다.** 추정한 페이지 번호를 만들어 넣지도 않는다.

HTML / HWPX

Phase 1에서 **결정하지 않는다.** 현재 parser baseline이 두 형식을 지원하지 않아 관측된 anchor가 없으며, anchor가 없는 상태에서 location 구조를 만드는 것은 §24가 금지한 추정이다.

미결정 상태의 location이 응답에 도달하면 **거부한다** — `null`로 내보내지 않는다. `null`은 "외부 위치를 알 수 없다"는 주장이고(HWP가 그 경우다), 미결정은 "외부 표현을 아직 정하지 않았다"이다. 두 가지는 다른 사실이며, 후자를 전자로 발행하면 결정되지 않은 것이 결정된 것처럼 계약에 실린다.

## 6.3 노출하지 않는 것

```
evidence_id        execution-scoped 내부 ID (§23, §26)
chunk_id           내부 영속 식별자
document_id        Citation에는 노출하지 않는다 (§4.5 Document 조회에서만 노출)
retrieval score    후보 간 비교 불가 (retrieval-benchmark-plan §4)
char span          내부 위치 표현
parser section / stream 식별자
chunk content      근거 원문
```

이 목록은 "응답에서 지운다"가 아니라 **`CitationResponse` 타입에 애초에 존재하지 않는다**는 의미다.

`document_id`는 이제 Document API(§4.4, §4.5)의 식별자로 외부 계약이다. 그러나 Citation에는 여전히 싣지 않는다. Citation에 추가하는 것은 External Citation Schema v1의 변경이며, 이번 Document API 결정의 범위가 아니다. 필요해지면 Citation schema 개정으로 별도로 결정한다(§10 A3).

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
CONVERSATION_NOT_FOUND   404
CONVERSATION_FORBIDDEN   403
DOCUMENT_NOT_FOUND       404
DOCUMENT_ALREADY_EXISTS  409
UNSUPPORTED_MEDIA_TYPE   415
NOT_FOUND                404
METHOD_NOT_ALLOWED       405
INTERNAL_ERROR           500
```

의미 구분

```
CONVERSATION_NOT_FOUND
    유효한 Conversation endpoint에서 지정한 conversation_id가 존재하지 않는 경우

DOCUMENT_NOT_FOUND
    유효한 Document endpoint에서 지정한 document_id가 등록된 문서가 아닌 경우

DOCUMENT_ALREADY_EXISTS
    같은 content hash(SHA-256)의 문서가 이미 등록된 경우

UNSUPPORTED_MEDIA_TYPE
    업로드한 파일의 bytes가 지원 형식(PDF, HWP)이 아닌 경우

NOT_FOUND
    등록되지 않은 HTTP route에 접근한 경우

METHOD_NOT_ALLOWED
    존재하는 route에 허용되지 않은 HTTP method를 사용한 경우
```

`CONVERSATION_NOT_FOUND`와 `NOT_FOUND`가 같은 404를 쓰면서도 분리되어 있는 이유는, 둘이 caller에게 서로 다른 행동을 요구하기 때문이다. 전자는 요청 대상이 없다는 뜻이고 후자는 요청 경로가 틀렸다는 뜻이다. 하나로 합치면 `conversation_id`가 없는 것인지 URL을 잘못 쓴 것인지 구분할 수 없다.

`NOT_FOUND`와 `METHOD_NOT_ALLOWED`는 **어떤 endpoint handler도 만들어내지 않는다.** 요청이 handler에 도달하기 전 routing 단계에서 나오므로 endpoint별 오류 목록에는 나타나지 않으며, 그래서 §4의 각 endpoint 설명이 아니라 여기에만 있다.

## 7.3 §31 taxonomy와의 관계

`code`는 §31의 세 분류를 **대체하지 않는다.** §31은 실행 결과를 Domain Result / Request Error / System Failure로 나누는 architecture boundary이고, `code`는 그 위에서 외부 caller가 다음 행동을 고를 수 있게 하는 transport-level 세분화다.

```
Request Error   → INVALID_REQUEST / CONVERSATION_NOT_FOUND / CONVERSATION_FORBIDDEN
                  DOCUMENT_NOT_FOUND / DOCUMENT_ALREADY_EXISTS / UNSUPPORTED_MEDIA_TYPE
                  NOT_FOUND / METHOD_NOT_ALLOWED
System Failure  → INTERNAL_ERROR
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
authentication / JWT / OAuth                 후속 Phase
Document API 관리자 인증 / 보호                후속 (§3.1, §10 A7)
streaming 방식과 프로토콜 (SSE / WebSocket)   PRD §5.1
Document 목록 / 삭제 / 수정 API                후속
Document document_id의 Citation 노출           후속 (§6.3)
Message 목록 API                             후속
pagination                                   후속
HTML / HWPX citation location                §24 — 관측된 anchor 없음
generation abstention의 외부 표현             §30 / F-007 / F-008
F-003 Conversation Context 선택 전략          System-Architecture §42.2 (외부 계약 아님)
Relational Database 제품                      System-Architecture §42
Backend ↔ AI Network Protocol                System-Architecture §42
```

---

# 10. Revisit Triggers

```
A1. authentication이 도입되어 X-Owner-Id가 verified identity로 대체될 때 (§3.1, §7.2)
    — 다른 owner의 Conversation에 대한 403/404 구분(존재 여부 노출)을 함께 재검토한다
A2. Streaming 프로토콜이 확정되어 chat 응답 형태가 달라질 때 (PRD §5.1)
A3. Citation에서 문서로 이동해야 하는 caller가 생겨 Citation에 document_id가 필요할 때 (§6.3)
    — Document API는 생겼고 document_id는 그 view에서 노출된다. Citation은 바뀌지 않았다
A4. HTML / HWPX parser가 생겨 location anchor가 관측될 때 (§6.2)
A5. §30 / F-007 / F-008이 generation abstention 표현을 확정할 때 (§5)
A6. API v2가 필요해질 때 — /api/v1은 그대로 두고 새 prefix를 추가한다
A7. Document API를 공개 배포할 때 — 관리자 인증 또는 네트워크 수준 보호가 먼저 필요하다 (§3.1)
```
