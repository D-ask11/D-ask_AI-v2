# ADR-005 — Public Student Pilot Access Boundary

# 1. Status

```
Decision status: Accepted (2026-10-03)
Implementation status: Application Implemented; Deployment Gates Pending
```

- 범위: OpenAI MVP의 첫 실제 배포인 **PUBLIC STUDENT PILOT**.
- 질문: 계정 없는 학생, administrator/operator, 운영 도구가 각각 어떤 HTTP capability에 접근할 수 있어야 하는가.
- 입력: 현재 API 계약과 runtime 구현, M5-3-1 Deployment Readiness Audit에서 확인한 배포 위험.
- 이 ADR은 access policy의 canonical owner다. endpoint의 wire contract는 `docs/product/api-specification.md`, CORS runtime 값은 `docs/m2-service-baseline.md` §2.14가 계속 소유한다.

`Accepted`는 정책이 결정되었다는 뜻이며 보호 장치가 구현되었다는 뜻이 아니다. §8의 release gate가 구현되기 전에는 이 Backend를 anonymous public traffic에 노출하지 않는다.

---

# 2. Context

첫 Pilot은 학생이 계정 생성이나 로그인 없이 학교 문서 기반 Q&A를 사용하고, 실제 질문·answer quality·citation UX·reliability를 관찰하는 것이 목적이다. OAuth나 account system을 먼저 도입하면 이 검증의 진입 장벽을 높인다.

이는 `functional-specification.md` §2.1의 역사적 Phase 1 범위를 학생 배포 MVP로 다시 정의하는 결정이 아니다. Phase 1/2에서 구축·검증한 현재 runtime을 처음 production-like 환경에 노출하는 **후속 deployment scope**만 정한다.

그러나 현재 Backend의 모든 route를 anonymous public capability로 취급할 수는 없다.

- `X-Owner-Id`는 caller가 정하는 anonymous ownership partition key이며 authentication, authorization 또는 verified identity가 아니다.
- Document 등록은 공용 Knowledge Base를 변경하고 parser와 embedding/GPU 작업을 실행한다.
- application-level rate limiting과 upload size limit이 없다.
- conversation, turn/idempotency, document registry와 search index는 process-local memory에 있다.
- 여러 Uvicorn worker는 state를 공유하지 않고 embedding model과 startup indexing을 worker마다 반복한다.
- CORS는 browser response 접근 정책이며 Backend 보호나 caller 인증 수단이 아니다.

따라서 이 ADR은 학생 Q&A capability와 Knowledge Base administration 및 operational capability를 분리한다.

---

# 3. Decision

## 3.1 Pilot policy

| 항목 | 결정 |
|---|---|
| Pilot mode | `PUBLIC STUDENT PILOT` |
| Student authentication | Pilot prerequisite가 아님 (`NOT REQUIRED FOR PILOT`) |
| `X-Owner-Id` | `CLIENT SCOPING ONLY`; authentication/authorization/verified identity가 아님 |
| Chat | `PUBLIC_STUDENT` |
| Conversation | `PUBLIC_STUDENT` |
| Document mutation | `ADMIN_ONLY` |
| Document metadata lookup | `ADMIN_ONLY` |
| Rate limiting | public release 전 필수; mechanism/threshold는 후속 결정 |
| Upload size limit | public release 전 필수 |
| CORS | 실제 frontend의 exact origin만 허용 |
| Application workers | single worker |
| Conversation persistence | `KNOWN_LIMITATION`; Pilot blocker가 아님 |
| Cloudflare Access | 학생 application 전체에는 요구하지 않음 |
| Admin protection | 필수; mechanism은 후속 결정 |
| OpenAPI/schema UI | `ADMIN_ONLY` |

학생은 현재 client/session에서 사용하는 `X-Owner-Id`로 conversation을 만들고, 질문하고, 자신의 partition에 있는 conversation과 message를 조회하고, 필요하면 conversation을 삭제할 수 있다. 장기 history 보존이나 verified ownership으로 표현하지 않는다. 값을 아는 caller는 같은 partition을 가장할 수 있고, process restart 후 conversation과 turn 기록은 사라진다.

Document metadata lookup은 원문이나 embedding을 반환하지 않지만 학생 Q&A 흐름에 필요하지 않고 Knowledge Base administration surface의 일부다. 학생에게 필요한 source 정보는 Chat citation contract가 제공한다. 따라서 `GET /api/v1/documents/{document_id}`도 `ADMIN_ONLY`다.

## 3.2 Endpoint classification

| Endpoint | Capability | Classification | 이유 |
|---|---|---|---|
| `GET /health` | process liveness 확인 | `INTERNAL_OPERATIONAL` | 제품 기능이 아니며 dependency readiness도 보장하지 않는다. supervisor/tunnel 관측용이다. |
| `POST /api/v1/conversations` | conversation 생성 | `PUBLIC_STUDENT` | 로그인 없는 학생 Q&A의 시작점이다. |
| `GET /api/v1/conversations` | client partition의 conversation 목록 | `PUBLIC_STUDENT` | 현재 client/session의 대화 접근에 필요하다. `X-Owner-Id`는 보안 identity가 아니다. |
| `GET /api/v1/conversations/{id}` | conversation metadata 조회 | `PUBLIC_STUDENT` | 현재 client/session의 대화 흐름에 필요하다. |
| `GET /api/v1/conversations/{id}/messages` | message history 조회 | `PUBLIC_STUDENT` | 현재 client/session에서 대화와 citation UX를 복원하는 데 필요하다. |
| `DELETE /api/v1/conversations/{id}` | conversation과 messages 삭제 | `PUBLIC_STUDENT` | 학생이 현재 client partition의 대화를 정리할 수 있어야 한다. |
| `POST /api/v1/chat` | retrieval·generation·citation 실행 | `PUBLIC_STUDENT` | Pilot의 핵심 Q&A capability다. abuse boundary가 선행되어야 한다. |
| `POST /api/v1/documents` | KB mutation, parse, embedding, index publication | `ADMIN_ONLY` | anonymous caller가 corpus와 GPU 자원을 변경·소비하게 해서는 안 된다. |
| `GET /api/v1/documents/{id}` | KB document metadata 조회 | `ADMIN_ONLY` | 학생 흐름에는 불필요하며 administration surface와 함께 보호한다. |
| `GET /openapi.json` | 전체 HTTP contract와 admin route discovery | `ADMIN_ONLY` | 학생 기능에 필요하지 않고 protected surface의 상세를 공개한다. |
| `GET /docs` | Swagger UI | `ADMIN_ONLY` | 운영·개발 편의용이며 student capability가 아니다. |
| `GET /redoc` | ReDoc UI | `ADMIN_ONLY` | 운영·개발 편의용이며 student capability가 아니다. |

`ADMIN_ONLY`와 `INTERNAL_OPERATIONAL`은 현재 코드가 이미 보호한다는 뜻이 아니다. 현재 FastAPI route는 그대로 노출된다. 후속 implementation은 network/edge/application 중 선택한 enforcement layer에서 이 분류를 강제해야 한다.

## 3.3 Invariants

후속 구현은 다음을 만족해야 한다.

1. Anonymous public caller는 `PUBLIC_STUDENT` capability만 사용할 수 있다.
2. Anonymous public caller는 document mutation과 document metadata lookup을 사용할 수 없다.
3. Authorized administrator/operator는 보호된 경로로 Document capability를 사용할 수 있다.
4. `PUBLIC_STUDENT` surface는 unbounded anonymous traffic에 노출되지 않는다.
5. Document upload는 authorization과 request-size limit을 통과한 뒤에만 parser/embedding을 실행한다.
6. CORS는 실제 frontend exact origin만 허용하며 `*`, arbitrary origin reflection, wildcard와 credentials의 조합을 사용하지 않는다.
7. Pilot application은 worker 하나로 실행한다.
8. `X-Owner-Id`를 authentication 또는 보안 identity로 표현하거나 로그·URL에 싣도록 권고하지 않는다.
9. conversation persistence를 process restart를 넘는 기능으로 약속하지 않는다.

---

# 4. Cloudflare Responsibility Boundary

Cloudflare Tunnel은 Backend를 origin에 직접 inbound-open하지 않고 노출하는 network exposure layer다.

```text
Student Browser → Frontend → Cloudflare → Cloudflare Tunnel → FastAPI
```

Cloudflare Access login을 학생 application 전체의 prerequisite로 두지 않는다. 이는 login-free Pilot 목표와 충돌한다.

Cloudflare rate limiting, WAF, IP-based abuse protection 및 admin route protection은 가능한 enforcement 후보지만 이 ADR이 제품·요금제·rule 또는 threshold를 선택하지 않는다. Cloudflare를 쓴다는 사실만으로 §3.3 invariants가 충족되었다고 간주하지 않는다.

---

# 5. Threat Scenarios

| Scenario | Current behavior | Desired Pilot behavior | Required follow-up control |
|---|---|---|---|
| A. 학생이 정상적으로 질문 | 임의 `X-Owner-Id`로 conversation/chat 가능 | 로그인 없이 정상 Q&A와 citation 사용 | exact-origin CORS, abuse control, 정상 flow smoke |
| B. 한 caller가 chat을 반복 호출 | application rate limit 없이 OpenAI 호출과 GPU query embedding 반복 가능 | 정한 budget/burst 안에서만 허용하고 초과 요청은 일관되게 거부 | enforcement layer, identity key, budget, burst, response, metrics 결정 |
| C. anonymous caller가 document upload 시도 | 현재 route가 인증 없이 parse/embed/index 가능 | parser/embedding 전에 거부 | admin authorization 또는 network/edge protection |
| D. 공격자가 임의 `X-Owner-Id` 사용 | 해당 값의 conversation을 읽고 삭제할 수 있음 | Pilot의 알려진 anonymous scoping 한계로 명시; security identity로 신뢰하지 않음 | unguessable client value 권고, URL/log 비노출, 장기 auth는 별도 결정 |
| E. 큰 파일 upload 시도 | body를 size guard 없이 읽고 parse/embed를 시도할 수 있음 | 정해진 한도에서 request를 거부하고 고비용 단계에 진입하지 않음 | proxy/application upload limit과 오류 계약 결정 |
| F. frontend를 거치지 않고 Backend URL 직접 호출 | CORS와 무관하게 non-browser caller가 직접 호출 가능 | public student route만 abuse boundary 아래 허용; admin/ops/docs는 거부 | edge/application route protection; CORS를 보안 경계로 사용하지 않음 |

---

# 6. Rationale and Trade-offs

## 6.1 Student authentication을 선행하지 않는 이유

- 실제 학생 사용의 진입 장벽을 낮춘다.
- 첫 Pilot의 질문은 RAG 품질, citation UX와 reliability다.
- account recovery, OAuth provider와 identity lifecycle은 이 Pilot의 핵심 범위가 아니다.

대가로 conversation confidentiality와 durable ownership을 보장하지 않는다. 이 제약은 숨기지 않고 product copy와 운영 안내에 반영한다.

## 6.2 Admin surface를 분리하는 이유

Document 등록은 단순 CRUD가 아니다. process-local Knowledge Base를 변경하고 native parser와 GPU embedding을 실행한다. 현재 size limit도 없으므로 anonymous public capability로 둘 근거가 없다.

## 6.3 OpenAPI/docs를 ADMIN_ONLY로 두는 이유

문서 UI는 개발과 운영에는 유용하지만 학생 Q&A에는 필요하지 않다. schema는 admin route와 request shape까지 공개한다. 숨김 자체가 인증을 대체하지는 않지만, student surface를 최소 capability로 유지하는 정책과 일치한다. 개발·운영자는 보호된 경로에서 계속 사용할 수 있다.

## 6.4 Single worker를 고정하는 이유

현재 conversation, turn/idempotency, document registry, index와 embedding model은 process-local이다. 여러 worker는 사용자 상태와 업로드 문서를 분기시키고 model/index를 중복 로드한다. shared persistence가 도입되면 재검토한다.

---

# 7. Alternatives Not Selected

| 대안 | 채택하지 않은 이유 |
|---|---|
| 전체 Backend anonymous public | admin mutation, unbounded upload와 운영 endpoint까지 노출한다. |
| 전체 application에 Cloudflare Access login 강제 | login-free student Pilot 목표와 충돌한다. |
| Pilot 전에 full application authentication 구현 | 초기 검증 범위를 account system으로 넓히고 학생 진입 장벽을 만든다. |
| CORS를 access control로 간주 | non-browser caller와 직접 HTTP 요청을 막지 못한다. |
| OpenAPI/docs public 유지 | student capability가 아니며 최소 공개 surface 원칙과 맞지 않는다. |
| conversation persistence를 release blocker로 지정 | 첫 Pilot의 우선 목표에 필수는 아니다. 제한을 명확히 알리고 후속 결정한다. |
| multiple workers로 처리량 확보 | process-local state와 GPU model 구조에서 correctness가 깨진다. |

---

# 8. Decision vs Implementation

## 8.1 Accepted now

- endpoint capability 분류와 `X-Owner-Id`의 제한된 의미
- login-free student Pilot
- admin/operational surface 분리
- public abuse boundary, admin authorization, upload size limit의 release requirement
- exact-origin CORS, single worker, in-memory persistence limitation
- student application 전체에 Cloudflare Access를 요구하지 않는 정책

## 8.2 Implementation state

- public/admin route enforcement — M5-3-5 application implemented
- administrator shared bearer authorization — M5-3-5 application implemented
- global public rate-limit ceiling — M5-3-5 application implemented (ADR-008)
- upload file-content size limit — M5-3-5 application implemented (ADR-008)
- OpenAPI/docs admin-only enforcement — M5-3-5 application implemented
- `/health` network restriction
- Cloudflare Tunnel, WAF, Access 또는 rate-limit configuration
- actual production secret/origin injection and server validation
- persistent conversation/message/turn storage

Public release gate: 위 항목 중 **route enforcement, public abuse protection, admin protection, upload size limit**이 구현·검증되기 전에는 Backend를 anonymous public traffic에 연결하지 않는다.

---

# 9. Consequences

## 9.1 Positive

- 학생은 계정 없이 Pilot 핵심 흐름에 진입한다.
- expensive KB mutation과 student Q&A의 권한 경계가 명확해진다.
- 후속 Cloudflare/application hardening이 만족해야 할 불변조건이 생긴다.
- 현재 process-local architecture의 한계를 과장 없이 수용한다.

## 9.2 Negative and accepted limitations

- `X-Owner-Id` 값을 아는 caller를 막지 못한다.
- restart 시 conversation/message/turn history가 사라진다.
- single worker로 처리량과 availability가 제한된다.
- enforcement 구현 전에는 accepted policy와 runtime behavior가 일치하지 않는다.

---

# 10. Follow-up Decisions

M5-3-7 또는 그 선행 작업은 다음을 결정하고 검증한다. 1, 2, 6의 Pilot
mechanism은 ADR-007이, 3, 5, 7의 Pilot contract는 ADR-008이 결정했으며
구현·deployment 검증은 아직 남아 있다.

1. public/admin/internal route별 enforcement layer
2. admin identity와 authorization mechanism
3. public rate-limit identity key, sustained budget, burst, response와 observability
4. OpenAI generation 비용과 GPU retrieval/embedding 자원을 함께 고려한 abuse model
5. upload request/body/file size limit과 조기 거부 위치
6. `/health`, `/docs`, `/redoc`, `/openapi.json`의 network routing
7. actual frontend origin과 `DASK_CORS_ALLOW_ORIGINS`
8. direct Backend caller에 대한 정책 검증

Runtime packaging 결정은 이 정책을 입력으로 삼되 protection mechanism을 임의로 선택하지 않는다.
ADR-007은 이 분류를 변경하지 않고 admin bearer enforcement와 `/health` public-ingress
제외 mechanism을 소유한다.

---

# 11. Revisit Triggers

- student authentication 또는 verified identity를 도입할 때
- persistent/shared conversation store를 도입할 때
- multiple worker나 여러 instance를 운영할 때
- Document API를 별도 admin service/surface로 분리할 때
- 학생에게 document browsing capability를 제공할 때
- Cloudflare 외의 exposure layer로 변경할 때
- Pilot을 anonymous public service의 장기 운영으로 확대할 때

---

# 12. This ADR Does Not Own

- endpoint request/response/error contract → `docs/product/api-specification.md`
- CORS middleware 값과 validation → `docs/m2-service-baseline.md` §2.14
- Public Student Pilot의 shared admin bearer와 operational route enforcement → ADR-007
- Public Student Pilot의 global rate limit, upload size와 production CORS input → ADR-008
- 장기 authentication provider 또는 account lifecycle → 후속 decision
- Pilot 이후 rate-limit identity/algorithm/threshold 변경 → 후속 decision
- Cloudflare product/configuration → 후속 deployment decision
- process supervisor/runtime packaging → ADR-006
- persistence product → System Architecture §42와 해당 후속 ADR
