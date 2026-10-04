# ADR-007 — Admin and Operational Access Enforcement

# 1. Status

```
Decision status: Accepted (2026-10-04)
Implementation status: Application Implemented; Network Gate Pending
```

- 범위: ADR-005의 `ADMIN_ONLY`와 `INTERNAL_OPERATIONAL` 분류를 OpenAI MVP
  Public Student Pilot에서 어떻게 강제할지 결정한다.
- 입력: ADR-005의 access policy, ADR-006과 M5-3-4의 host-native runtime,
  현재 FastAPI route/error contract 및 systemd `EnvironmentFile` contract.
- ADR-005가 endpoint classification의 canonical owner이고,
  `docs/product/api-specification.md`가 HTTP wire contract의 canonical owner다.
  이 ADR은 그 분류를 복제하거나 바꾸지 않고 **enforcement mechanism과
  deployment boundary**만 소유한다.

Application bearer guard, protected docs/OpenAPI, runtime/preflight validation은
M5-3-5에서 구현됐다. `/health` public-ingress exclusion과 actual server validation은
아직 deployment gate다. §13의 release gate가 모두 검증되기 전에는 Backend를
anonymous public traffic에 연결하지 않는다.

---

# 2. Context

현재 application은 `PUBLIC_STUDENT`, `ADMIN_ONLY`, `INTERNAL_OPERATIONAL`을
구분하지 않는다. Document route와 FastAPI 기본 docs/OpenAPI route는 anonymous
caller에게 열려 있고 `/health`도 같은 listener에서 응답한다. 인증·인가
middleware, admin dependency와 admin credential setting은 없다.

M5-3-4 runtime은 다음 경계를 고정한다.

```text
systemd service
  → Uvicorn factory, one worker
  → 127.0.0.1:8000
  → secrets/configuration from /etc/dask/dask.env (root-owned, mode 0640)

local operator/smoke → http://127.0.0.1:8000/health
public traffic       → Cloudflare Tunnel/reverse proxy → 127.0.0.1:8000
```

Loopback bind는 origin port를 Internet에 직접 열지 않지만 tunnel이 전달하는
route까지 제한하지는 않는다. 따라서 application protection과 public ingress
routing은 서로 대체하지 않는다. CORS도 browser response policy일 뿐 어느
route의 인증 또는 network restriction도 제공하지 않는다.

`X-Owner-Id`는 ADR-005와 API specification이 정한 anonymous client partition
key다. 이것을 admin credential로 승격하거나 student identity로 신뢰할 수 없다.

---

# 3. Decision Drivers

중요도 순서의 critical driver는 다음과 같다.

1. secret 누락이나 잘못된 설정이 `ADMIN_ONLY`를 public으로 열어서는 안 된다.
2. 현재 단일 host·단일 operator 규모에서 OAuth/account database를 선행하지 않는다.
3. Document upload의 parser/embedding 작업 전에 authorization을 끝낸다.
4. 기존 protected systemd `EnvironmentFile`, loopback bind와 local health smoke를
   그대로 사용할 수 있어야 한다.
5. student route에는 login이나 credential을 추가하지 않는다.
6. Cloudflare 제품 또는 아직 정하지 않은 routing rule에 admin 보호 전체를
   의존하지 않는다.
7. secret이나 credential 비교 결과가 log/error에 노출되어서는 안 된다.

---

# 4. Considered Options

| Option | Security and fit | Operational cost | Decision |
|---|---|---|---|
| Environment-backed high-entropy bearer secret | TLS 안에서 possession을 `ADMIN_ONLY` capability로 매핑한다. application이 직접 fail-closed할 수 있고 현재 env-file과 맞는다. | 단일 secret 배포·rotation과 restart가 필요하며 개인 identity/audit은 없다. | **Selected for ADMIN_ONLY** |
| Cloudflare Access/service token | edge identity와 policy를 제공할 수 있다. | Cloudflare 제품·rule·trusted-header 경계를 먼저 결정해야 하고 direct localhost access에는 별도 통제가 필요하다. | Not selected now; revisit candidate |
| Network-only isolation | `/health`처럼 local probe에 적합하다. | 같은 listener의 admin API를 원격 operator가 쓸 경우 별도 route/listener/proxy 설계가 필요하다. | **Selected for `/health` only** |
| OAuth/JWT/RBAC | individual identity, expiry, role separation과 audit 기반을 제공한다. | provider, key lifecycle, account/RBAC 저장소와 UI를 새로 도입한다. 현재 Pilot 범위를 크게 넘는다. | Not selected |
| Separate operational/admin listener | network separation이 명확하다. | 두 listener의 lifecycle, routing과 deployment contract가 새로 필요하다. | Not selected for this Pilot |

선택은 기능 개수의 합계가 아니다. 현재 critical driver는 application이 독립적으로
admin route를 fail-closed하고, 기존 protected env-file과 single-host operation을
재사용하며, student path를 바꾸지 않는 것이다. Shared bearer secret은 이 조건을
가장 작은 변경으로 만족한다. `/health`에는 반대로 application credential을
추가하는 것보다 이미 존재하는 loopback local probe와 public routing exclusion이
더 단순하고 안정적이다.

---

# 5. ADMIN_ONLY Credential

## 5.1 Capability model

```text
valid administrator bearer secret possession → ADMIN_ONLY capability
```

이는 개인 administrator를 식별하는 full authentication system이 아니다.

- individual administrator identity와 per-user audit identity가 없다.
- role과 per-route permission을 구분하지 않는다.
- 모든 authorized operator는 하나의 동일한 capability를 가진다.
- student authentication을 제공하지 않는다.
- `X-Owner-Id`는 authentication/authorization에 참여하지 않는다.

## 5.2 Transport

ADMIN_ONLY request는 다음 header를 사용한다.

```http
Authorization: Bearer <DASK_ADMIN_BEARER_SECRET value>
```

scheme은 case-insensitive `Bearer`이고 credential 값은 exact opaque comparison이다.
query string, cookie, form field, `X-Owner-Id` 또는 URL로 credential을 전달하지 않는다.
Credential은 TLS가 끝나는 public edge까지 HTTPS로 보호되어야 하며 edge에서
loopback origin까지는 동일 host의 tunnel/reverse-proxy connection만 사용한다.
Backend origin port는 계속 `127.0.0.1`에 bind하며 Internet-facing listener가 아니다.

Secret comparison은 timing leakage를 줄이기 위해 constant-time primitive를 쓴다.
Header 원문, secret, prefix, digest, 비교 결과를 log·exception·response에 기록하지
않는다. Request log에는 기존 method/path/status/request ID만 남긴다.

## 5.3 Enforcement position

Application layer는 ADR-005가 분류한 정확한 method/path와 docs supporting route를
handler 및 고비용 작업 전에 보호한다. 특히 Document upload authorization은 file
body를 application use case가 읽고 parser/embedding을 실행하기 전에 끝나야 한다.
Unknown route를 `PUBLIC_STUDENT`로 간주하는 allow-by-default 분류는 금지한다.

FastAPI 기본 docs route에 겉 middleware만 추가한 채 다른 schema route를 남겨 두는
구조는 허용하지 않는다. 구현은 default docs/OpenAPI routes를 disable하고 동일한
admin guard를 거치는 explicit route를 등록한다. Guard를 공유해 네 endpoint의
policy가 갈라지지 않게 한다.

---

# 6. Failure Semantics

HTTP body와 code는 `docs/product/api-specification.md` §7이 소유한다.

| Condition | HTTP | Error code | Additional header |
|---|---:|---|---|
| `Authorization` 없음 | 401 | `ADMIN_AUTHENTICATION_REQUIRED` | `WWW-Authenticate: Bearer` |
| scheme/형식이 잘못됨 | 401 | `ADMIN_AUTHENTICATION_REQUIRED` | `WWW-Authenticate: Bearer` |
| bearer secret 불일치 | 401 | `ADMIN_AUTHENTICATION_REQUIRED` | `WWW-Authenticate: Bearer` |
| server admin secret 미설정(local/test에서 request 도달) | 503 | `ADMIN_AUTHENTICATION_UNAVAILABLE` | 없음 |

Missing, malformed와 incorrect credential은 같은 status, code와 고정 message를
사용한다. Shared-secret 모델에는 credential 검증 뒤 별도의 role authorization
단계가 없으므로 이 경우 403을 쓰지 않는다. 차이를 body나 log에 노출해 credential
oracle을 만들지 않는다.

`ADMIN_AUTHENTICATION_UNAVAILABLE`은 configuration detail이나 variable name을
응답에 싣지 않는다. 재시도로 해결될 수 없는 operator configuration failure이며
operator log도 secret 값 없이 configuration이 unavailable하다는 사실만 기록한다.

---

# 7. Secret and Configuration Contract

## 7.1 Variable and value

```text
DASK_ADMIN_BEARER_SECRET
```

값은 CSPRNG로 생성한 정확히 32-byte 값을 unpadded base64url로 encoding한 43 ASCII
characters다. 이 shape는 값의 entropy를 사후 증명하지는 않지만 빈 값, 사람이 고른
짧은 password와 shell/env-file에서 위험한 문자를 fail-closed로 거부한다. 실제 값은
repository, unit body, command line, test snapshot 또는 deployment artifact에 넣지 않는다.

`/etc/dask/dask.env`는 ADR-006/M5-3-4와 같이 root가 소유하고 service group만 읽는
mode `0640`을 유지한다. Example file에는 빈 placeholder만 둔다.

## 7.2 Required and fail-closed behavior

- `DASK_ENVIRONMENT=production`: preflight가 secret의 존재와 shape를 값 출력 없이
  검증한다. Runtime도 독립적으로 검증하며 누락/invalid이면 application startup이
  실패한다. Preflight만 통과했다고 runtime check를 생략하지 않는다.
- local/unit test: secret 없이 application을 만들 수는 있지만 모든 `ADMIN_ONLY`
  request는 `503 ADMIN_AUTHENTICATION_UNAVAILABLE`로 거부한다. Test가 authorized
  behavior를 검증할 때만 conforming test secret을 명시적으로 주입한다.
- 어떤 environment에서도 secret 부재가 protection disable 또는 anonymous allow로
  해석되지 않는다. 설정된 값이 invalid하면 startup configuration error다.

## 7.3 Rotation

이 Pilot은 한 시점에 secret 하나만 허용한다. Operator가 protected env-file의 값을
새 CSPRNG value로 바꾸고 service를 restart한 뒤 새 credential로 smoke한다. 이전
secret은 restart 시 즉시 무효화된다. Overlap/grace period와 secret identifier는 없다.
따라서 rotation에는 짧은 admin-only interruption과 operator coordination이 필요하다;
student routes는 credential을 사용하지 않는다.

---

# 8. Docs and OpenAPI

ADR-005가 분류한 `/docs`, `/redoc`, `/openapi.json`과 FastAPI Swagger UI의 supporting
route인 `/docs/oauth2-redirect`는 모두 `ADMIN_ONLY`다. Supporting route는 현재 admin
mechanism이 OAuth를 사용하지 않더라도 framework surface의 일부이므로 public bypass로
남겨 두지 않는다.

후속 구현은 FastAPI app 생성 시 기본 docs/OpenAPI endpoints를 disable하고, 다음 네
route를 explicit하게 등록해 같은 bearer guard 뒤에서 제공한다.

```text
GET /docs
GET /redoc
GET /openapi.json
GET /docs/oauth2-redirect
```

OpenAPI schema에는 `HTTPBearer` admin security scheme과 두 Document operation의
security requirement를 표시한다. 이는 machine-readable contract이며 protection
자체를 대신하지 않는다. Student operation에는 security requirement를 추가하지 않는다.
Docs HTML, supporting route와 schema 중 하나라도 anonymous로 남기는 partial
protection은 허용하지 않는다.

일반 browser navigation은 임의의 bearer header를 붙이지 않고, protected `/docs`가
내려간 뒤 Swagger UI의 `/openapi.json` fetch도 최초 navigation의 bearer를 자동으로
재사용하지 않는다. Secret을 query string이나 rendered HTML/JavaScript에 넣어 이를
우회하지 않는다. 따라서 이번 Pilot에서 canonical admin client는 curl 같은
header-capable tooling이다. Interactive docs가 필요해지면 Cloudflare Access 같은
browser session identity 또는 별도 admin session mechanism을 먼저 결정한다. 보호된
HTML route가 존재한다는 사실은 ordinary browser에서 interactive UI가 바로 작동한다는
약속이 아니다.

---

# 9. `/health` Enforcement

`GET /health`는 application credential을 요구하지 않는다. ADR-005의
`INTERNAL_OPERATIONAL` 분류는 다음 network boundary에서 강제한다.

1. Uvicorn은 계속 `127.0.0.1:8000`에만 bind한다.
2. systemd/local operator와 `scripts/deploy/smoke.py`는
   `http://127.0.0.1:8000/health`를 credential 없이 호출한다.
3. Public student ingress는 explicit allowlist로 public student paths만 전달하며
   `/health`를 publish하거나 wildcard path fallback으로 origin에 전달하지 않는다.
4. Admin routes를 같은 tunnel/listener를 통해 전달하더라도 application bearer
   protection을 통과해야 한다. Network routing은 이를 대체하지 않는다.
5. CORS는 `/health` enforcement evidence로 인정하지 않는다.

현재 repository에는 Cloudflare ingress configuration이 없으므로 3번은 아직
구현·검증되지 않은 deployment prerequisite다. 이 ADR은 Cloudflare product, rule
syntax 또는 configuration file을 선택하지 않는다. Public ingress가 explicit path
allowlist를 제공하지 못하면 `/health`를 public surface에서 제외하는 별도 reverse
proxy/listener design을 먼저 결정해야 하며, 전체 backend wildcard forwarding으로
release해서는 안 된다.

`/health`는 계속 process liveness만 뜻하며 dependency readiness나 public monitoring
endpoint로 확대되지 않는다.

---

# 10. Security Invariants

1. Admin secret absence must never make `ADMIN_ONLY` public.
2. Invalid admin credential must never fall through to `PUBLIC_STUDENT` behavior.
3. `X-Owner-Id` must never grant `ADMIN_ONLY` access.
4. CORS must never be treated as authentication or authorization.
5. `/docs`, `/redoc`, `/openapi.json` and `/docs/oauth2-redirect` share one
   non-bypassable `ADMIN_ONLY` guard.
6. `/health` must not be reachable through the public student ingress.
7. Secrets and presented credentials must not appear in logs, error messages,
   tracebacks, test snapshots or repository files.
8. `PUBLIC_STUDENT` routes remain anonymous and retain existing owner-scoping
   semantics.
9. Authorization precedes Document parsing, embedding and index publication.
10. Direct origin access remains loopback-only; TLS is required on remote ingress.

---

# 11. Consequences and Known Limitations

## 11.1 Positive

- Admin routes fail closed independently of Cloudflare-specific identity products.
- Existing systemd env-file and single-host runtime carry the only new secret.
- Student APIs and `X-Owner-Id` semantics do not change.
- Local health smoke remains credential-free and stable.
- OAuth, account storage and RBAC are not introduced before the Pilot needs them.

## 11.2 Costs and limitations

- One shared secret cannot identify which administrator acted.
- There is no per-user revocation, role separation, expiry, scope or audit identity.
- Rotation requires env-file replacement and process restart; there is no overlap.
- A leaked secret grants every `ADMIN_ONLY` capability until rotation.
- Bearer security depends on HTTPS at remote ingress and protected host/env-file access.
- Ordinary browser navigation만으로 protected Swagger/ReDoc를 interactive하게 사용할 수
  없다. Header-capable tooling을 쓰며 secret-in-query/HTML workaround는 허용하지 않는다.
- Network routing for `/health` is a release prerequisite not implemented here.
- Rate limiting and upload size controls remain separate release gates.

---

# 12. Reconsideration Triggers

Revisit this decision when any of the following becomes true.

- more than one administrator needs distinguishable identity or audit history;
- role separation, per-route authorization or an admin UI is required;
- third-party operators or multiple service-to-service admin clients are added;
- restart-based single-secret rotation becomes operationally unacceptable;
- Cloudflare Access is selected as the canonical identity layer;
- horizontal scaling or multiple backend instances require coordinated secret lifecycle;
- regulatory/security requirements demand expiry, MFA or attributable identity;
- admin capability is split into a separate service/listener.

---

# 13. Implementation Ownership and Remaining Release Gates

M5-3-5-1 owns application implementation and deterministic tests for:

- bearer configuration and constant-time validation;
- exact ADMIN_ONLY route enforcement before expensive work;
- protected custom docs/OpenAPI routes;
- error envelope, `WWW-Authenticate`, logging/redaction and fail-closed behavior;
- production preflight/startup validation and local/test injection behavior.

The following remain required before `PUBLIC_RELEASE_READY`:

- M5-3-5-1 implementation and regression/security tests;
- public ingress configuration proving `/health` is not routed;
- public abuse/rate-limit protection;
- upload size enforcement before expensive processing;
- exact production frontend CORS origin;
- Cloudflare/tunnel and actual server validation.

This ADR alone does not satisfy any implementation gate.

---

# 14. Ownership Boundary

- route classification and anonymous Pilot policy → ADR-005
- runtime packaging, systemd, loopback bind and env-file placement → ADR-006/M5-3-4
- HTTP status, header and error envelope → `docs/product/api-specification.md`
- CORS runtime values → `docs/m2-service-baseline.md` §2.14
- admin enforcement mechanism and health ingress boundary → this ADR
- Cloudflare product/rule/configuration → later deployment decision
- rate limit and upload-size mechanisms → their later decisions
