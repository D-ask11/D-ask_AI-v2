# ADR-008 — Public Pilot Abuse, Upload and CORS Controls

# 1. Status

```
Decision status: Accepted (2026-10-04)
Implementation status: Application Implemented; Deployment Validation Pending
```

- 범위: ADR-005가 public release gate로 남긴 public abuse ceiling, Document upload
  size와 production CORS required-input contract.
- ADR-005는 route classification owner, ADR-007은 admin/operational enforcement
  owner, API specification은 HTTP error contract owner다.

---

# 2. Decision

## 2.1 Global public rate limit

`PUBLIC_STUDENT` route 전체가 application process 하나의 global fixed-window
bucket을 공유한다.

```text
limit       60 requests
window      60 seconds
storage     process memory
scope       PUBLIC_STUDENT only
exceeded    429 RATE_LIMIT_EXCEEDED + Retry-After
```

Accepted request가 빈 window를 시작한다. 60번째 request는 허용하고 같은 window의
61번째부터 거부한다. `Retry-After`는 현재 window가 끝날 때까지 남은 초를 올림한
양의 정수다. Window가 끝난 뒤 첫 request가 새 window를 시작한다.

`ADMIN_ONLY`와 `INTERNAL_OPERATIONAL` request는 bucket을 소비하지 않는다. Process
restart는 state를 초기화한다. ADR-006의 single-worker 조건 때문에 process-local state
하나가 Pilot application 전체의 ceiling이다.

이것은 비용·abuse의 상한이지 공정한 per-user quota가 아니다. Trusted proxy boundary가
없으므로 `CF-Connecting-IP`, `X-Forwarded-For`, `request.client`, `X-Owner-Id`를 caller
identity로 사용하지 않는다. Redis나 외부 limiter를 추가하지 않는다.

## 2.2 Document upload size

Document의 uploaded file content는 최대 `10,485,760` bytes(10 MiB)다. Boundary는
inclusive다. 정확히 10 MiB는 허용하고 1 byte라도 크면 parser, embedding 또는 index
publication 전에 `413 UPLOAD_TOO_LARGE`로 거부한다.

Actual multipart file-part bytes를 streaming parse 중 계수한다. `Content-Length`는
file 크기를 정확히 증명하지 못하므로 hard cap을 대체하지 않는다. Header가 없거나
거짓이어도 actual bytes cap이 적용된다. Unbounded bytes object를 먼저 만든 뒤 검사하는
방식은 허용하지 않는다.

설정은 `DASK_DOCUMENT_UPLOAD_MAX_BYTES`이며 local/test에서 deterministic boundary test를
위해 주입할 수 있다. `DASK_ENVIRONMENT=production`은 canonical `10485760`만 허용한다.

## 2.3 Production CORS

Actual frontend origin은 deployment input이다. Source나 ADR에 hostname을 고정하지 않는다.
`DASK_ENVIRONMENT=production`에서는 `DASK_CORS_ALLOW_ORIGINS`에 한 개 이상의 canonical
exact origin이 필수다. 기존 wildcard 금지, canonicalization, `credentials=false` 규칙은
그대로다. Runtime과 deployment preflight가 독립적으로 fail-closed validation한다.

---

# 3. Configuration Contract

Rate values도 Settings에 기록한다.

```text
DASK_PUBLIC_RATE_LIMIT_REQUESTS=60
DASK_PUBLIC_RATE_LIMIT_WINDOW_SECONDS=60
DASK_DOCUMENT_UPLOAD_MAX_BYTES=10485760
```

Local/test는 결정적 test를 위해 positive value를 주입할 수 있다. Production은 위 Pilot
값과 다르면 startup/preflight failure다. 이는 운영 tuning surface가 아니라 canonical
contract를 runtime identity에 명시하는 설정이다.

---

# 4. Limitations and Reconsideration

- Global bucket은 한 abusive caller가 모든 학생의 budget을 소진할 수 있다.
- Restart가 rate state를 초기화한다.
- Multiple workers/instances에서는 process별 bucket이 생기므로 이 결정을 그대로 쓸 수 없다.
- Trusted Cloudflare client-IP boundary가 결정·검증되면 per-client limit을 재검토한다.
- 실제 traffic/cost evidence가 생겨 60/60 또는 10 MiB가 부적절하면 canonical decision을
  먼저 바꾼다.
- Resumable/streaming upload 또는 별도 object storage를 도입하면 upload accounting 위치를
  재검토한다.
- Production frontend가 여러 origin을 필요로 하면 명시적인 exact-origin 목록으로 제공한다.

---

# 5. Ownership and Remaining Gate

- 이 ADR: limiter algorithm/scope/value, upload bytes/value, production CORS required input
- API specification: 429/413 error codes, messages and headers
- M5-3-5 implementation: Settings, middleware/parser, preflight and tests
- Deployment: actual frontend origin value와 Cloudflare ingress validation

`/health` public-ingress exclusion과 actual server validation은 이 application decision으로
완료되지 않는다.
