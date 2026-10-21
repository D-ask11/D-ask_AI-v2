# ADR-018 — Error Reporting with Sentry (M9 Observability)

# 1. Status

```
Decision status: Proposed (2026-10-20). 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: M9에서 구현·테스트했다(§9). 기본값은 꺼짐(`DASK_SENTRY_DSN` 미설정)이며, 켜기 전에는 아무것도 전송하지 않는다.
Server-side `user.geo` removal: **개발 프로젝트에서 확인됨, 운영 프로젝트는 미확인** (§3.11, A-4 Open). 규칙 `[Remove][Anything] from [$user.geo.**]`을 개발 프로젝트에 설정했고, 규칙 이후의 최신 이벤트 JSON에서 `user.geo`의 **모든 값이 `null`**이며 `_meta`에 스크러빙 기록이 있음을 확인했다(운영자 보고, 2026-10-21; 이 저장소 쪽에서 직접 본 것이 아니다). 키가 사라진 것이 아니라 값이 `null`로 바뀐 형태다. 이 확인은 `user.geo`에 대한 것이며 다른 `user` 필드·규칙 이전 이벤트·조직 규칙 우선순위·운영 프로젝트는 포함하지 않는다.
Production activation: 허가되지 않았다. 실제 Sentry 프로젝트와 DSN 발급, 데이터 보관·지역 검토, 서버 측 `user.geo` 제거 규칙은 이 문서 밖의 결정이다(§8 A-1, A-2, A-4).
```

- 범위: **서버 오류를 외부 오류 수집 서비스(Sentry)로 보내는 방법과, 무엇을 절대 보내지 않는가.**
- 범위 밖: 지표·트레이싱·프로파일링·로그 수집 스택(NFR-O03), 알림 정책, Sentry 조직/프로젝트 운영. 이 ADR은 System-Architecture §42의 `Observability Stack` 전체를 확정하지 않는다(§4).
- API 계약, 오류 응답 형식, Request ID, 구조화 로깅(`dask.log`)은 바꾸지 않는다.

---

# 2. Context

확인된 사실(2026-10-20, 이 저장소):

- 오류는 두 경로로 나간다. `SystemFailure`(LLM·DB·검색 저장소·파서·provider 실패)는 전용 핸들러가 500 `INTERNAL_ERROR`로 바꾸고, 그 밖의 처리되지 않은 `Exception`은 catch-all 핸들러가 같은 500을 만든다(`dask.api.errors`).
- 운영자가 보는 곳은 journald의 JSON 로그뿐이다. 로그에는 예외 타입과 **메시지**(`error_message`)가 있고 스택 프레임은 없다(`dask.log.JsonFormatter`, §32).
- `dask.log`의 독스트링은 "관측 벤더가 선택되지 않았다(§42)"고 쓴다.
- Sentry SDK 2.72.0의 기본값(설치본을 읽어 확인): 스택 프레임 지역변수 수집(켜짐), 요청 본문 첨부(`max_request_body_size`), `LoggingIntegration`이 `ERROR` 로그를 이벤트로 승격(핸들러가 이미 잡은 오류가 두 번 보고된다), OpenAI·SQLAlchemy·httpx·HuggingFace 통합 자동 활성화. `X-Owner-Id`는 SDK의 기본 민감 키 목록에 없다.
- Starlette `ServerErrorMiddleware`는 catch-all 핸들러 실행 뒤 예외를 다시 던지므로 SDK의 ASGI 래퍼가 잡는다. 그러나 `SystemFailure`는 `status_code`가 없는 처리된 예외라 SDK가 서버 오류로 취급하지 않는다. 명시적 캡처가 없으면 가장 중요한 오류군이 수집되지 않는다.
- `BaseHTTPMiddleware`(요청 상관 미들웨어)가 있는 스택에서 처리되지 않은 예외는 SDK에 `ExceptionGroup`으로 감싸져 도착한다(실측).

---

# 3. Decision

## 3.1 오류만 보낸다

트레이싱·프로파일링·로그 전달·breadcrumb·세션은 켜지 않는다(`traces_sample_rate`/`profiles_sample_rate`/`profile_session_sample_rate`는 `None`, `enable_logs=False`, `max_breadcrumbs=0`, `auto_session_tracking=False`, transaction은 `before_send_transaction`이 버린다). Session Replay는 Python SDK에 없고 다루지 않는다. 시험이 이 옵션 값들과 "flush 뒤 전송된 항목이 `event`뿐"임을 고정한다.

세션을 끄는 이유(2026-10-21 실측): ASGI 통합은 요청마다(오류 여부와 무관하게, 4xx·정상 응답 포함) 세션 집계를 만들고, 이것은 `sessions` envelope 항목으로 별도 전송된다. `before_send`는 `event`에만 적용되므로 allowlist의 통제 밖이다. 내용은 `environment`·`release`·시작 시각·종료 상태 개수뿐이라 개인정보는 없었으나, "오류만 보낸다"와 모순이고 정상 트래픽마다 제3자로 데이터가 나간다. 대가: Sentry의 release health(crash-free session 비율)를 쓰지 못한다. 이 ADR의 범위(오류 보고)에는 필요하지 않다.

## 3.2 이벤트 내용은 허용 목록(allowlist)으로 정한다

`dask.observability.scrub_event`가 `before_send`에서 이벤트를 **새로 만든다.** 나가는 것: 이벤트 id·시각·level·environment, SDK 이름/버전, 런타임 이름/버전, HTTP method, 엔드포인트 함수 이름, 예외 type·module, 프레임(`filename`/`function`/`module`/`lineno`/`in_app`; **소스 텍스트는 보내지 않는다**), 태그 `request_id`·`component`·`phase`. 나머지는 전부 버려진다. 제거 목록 방식이 아닌 이유: SDK가 필드를 더하면 제거 목록은 조용히 새지만 허용 목록은 조용히 줄어든다. 이벤트를 재구성하지 못하면(예외 발생) 이벤트를 **보내지 않는다.**

SDK 쪽에서도 `data_collection`으로 사용자·쿠키·헤더·본문·쿼리·gen_ai·DB 쿼리·프레임 변수·소스 줄(`frame_context_lines=0`)을 끈다(첫 번째 벽). `send_default_pii`는 SDK가 deprecated로 표시해서 쓰지 않는다. 허용 목록이 두 번째 벽이다.

## 3.3 예외 메시지는 모두 `[redacted]`

예외 `value`는 라이브러리와 D-ask가 운영자를 위해 쓴 글이고, 질문·모델 답변·provider 응답 본문·DB URL이 들어갈 수 있다(실측: 기존 JSON 로그의 `error_message`에도 그대로 들어간다). 이벤트의 모든 예외 — `__cause__`/`__context__` 체인의 각 항목을 포함 — 의 메시지를 치환한다. 정규식 스크러빙은 누락이 없다고 보장할 수 없어 채택하지 않았다. 대가는 진단 정보 감소이며, 메시지는 `request_id`로 journald에서 찾는다.

그룹핑은 예외 타입과 스택을 쓰므로 유지된다(§6).

## 3.4 활성화와 환경

`DASK_SENTRY_DSN`이 있으면 켜지고 없거나 비어 있으면 SDK를 초기화하지 않는다(`Settings.sentry_dsn`, `repr`에서 제외). 환경 구분은 기존 `DASK_ENVIRONMENT`(`Settings.environment`)다. DSN은 환경변수(`/etc/dask/dask.env`)에만 두며 소스·예제 파일에는 값이 없다(NFR-S04).

## 3.5 초기화 위치

`create_app`과 `create_openai_app`이 `configure_logging` 직후, 그리고 어셈블리·코퍼스 적재·모델 적재 **이전**에 `init_sentry`를 호출한다. 두 팩토리 모두인 이유: `create_openai_app`은 `create_app` 앞에서 가장 오래 걸리고 가장 자주 실패하는 일(코퍼스, 임베딩 모델)을 하기 때문이다. 두 번째 호출은 아무것도 하지 않는다(DSN이 있는 클라이언트가 이미 있으면 유지). 팩토리 본문은 `report_startup_failure()`로 감싸 어셈블리 중 예외를 보고하고(`phase=startup`) 프로세스가 죽기 전에 flush한 뒤 그대로 다시 던진다. 중첩된 두 겹이 같은 예외를 한 번만 보고하는 것은 SDK의 dedupe 통합이 맡고 시험이 고정한다.

`load_settings`가 실패하면 DSN을 아직 읽지 못했으므로 보고할 수 없다. 이것은 설계된 한계이며 운영 문서에 적었다(`deploy/README.md` "Error reporting").

## 3.6 `SystemFailure`는 명시적으로 한 번 보고한다

`_system_failure` 핸들러가 응답을 만들기 전에 `capture_system_failure(exc)`를 호출한다(`component`·`request_id` 태그). 응답 본문·상태·헤더는 바뀌지 않는다. 처리되지 않은 예외는 SDK가 자동으로 한 번 잡는다. 시험이 각 경우 정확히 1건, 4xx는 0건임을 고정한다.

## 3.7 통합은 둘뿐이다

`auto_enabling_integrations=False`, 명시 통합은 Starlette·FastAPI(`transaction_style="endpoint"`: URL의 conversation_id 대신 함수 이름). `LoggingIntegration(level=None, event_level=None)`로 로그를 이벤트·breadcrumb로 쓰지 않는다. 이유는 §2의 기본값 목록이다.

## 3.8 잘못된 DSN은 서비스를 멈추지 않는다 (fail-open)

DSN 형식 오류는 경고 로그(`error_type`만, DSN 값은 쓰지 않음)를 남기고 보고 없이 기동한다. 이 저장소의 다른 설정은 잘못되면 기동을 거부하지만, 관측 설정이 가용성을 결정해서는 안 된다고 판단했다. 반대로 이벤트는 fail-closed다: 깨끗함을 보일 수 없으면 보내지 않는다.

## 3.9 공개 디버그 엔드포인트는 두지 않는다

검증은 `scripts/sentry_smoke.py`가 맡는다. 서빙되는 앱이 아니라 실제 예외 핸들러·상관 미들웨어·`init_sentry`를 쓰는 별도의 프로세스 내부 앱을 만들어 실패 경로 두 개를 호출한다. `--dry-run`(기본)은 나갈 이벤트를 출력하고 표식 문자열이 남아 있으면 종료 코드 1이다. `--send`는 `DASK_ENVIRONMENT=production`을 거부한다. `--send`는 **수신 성공을 검증하지 않는다**: SDK는 백그라운드로 전송하고 `flush`는 성공/실패를 알려 주지 않으므로, 종료 코드 0과 출력 문구는 "SDK에 넘겼다"는 뜻일 뿐이며 도착 여부는 출력된 `request_id` 태그로 Sentry에서 확인한다.

## 3.10 의존성

`sentry-sdk[fastapi]>=2.72,<3` (`uv.lock` 갱신). 다른 의존성처럼 주 버전 상한을 둔다. SDK의 이벤트 모양이 minor 사이에 달라질 수 있고 허용 목록이 그것을 흡수하지만, 올릴 때는 `tests_app/test_observability.py`가 모양 변화를 잡는다.

## 3.11 Sentry 서버가 만드는 필드: `user.geo`는 코드로 막을 수 없다

개발 프로젝트에서 받은 실제 이벤트 JSON에 SDK가 보내지 않은 값이 있었다(2026-10-21 확인, 원본 IP·사용자 ID는 없음).

```json
"user": {"geo": {"country_code": "KR", "city": "…", "subdivision": "…", "region": "…"}}
```

**구분(사실 / 근거):**

- SDK가 보낸 것이 아니다. 설치된 SDK 2.72.0 소스에는 `geo`를 쓰는 곳이 없다. 실제 앱에서 예외를 내고 전송 envelope 전체(헤더+payload)를 열어 보면 `user`·`geo`·`ip_address`·클라이언트 IP·`X-Forwarded-For`·세션 항목이 없다. `scrub_event`는 `user`를 허용 목록에 넣지 않는다. 시험이 이를 고정한다(§6).
- Sentry 서버(Relay)가 이벤트를 전달한 **연결의 주소**(이 서비스가 나가는 공인 IP, 또는 그 앞의 프록시가 전달한 주소)로 geo를 조회해 채운다. Sentry 문서(Server-Side Data Scrubbing, "Geographic Information"): "Geographic information is extracted from the user's IP address. This occurs even if the setting to stop storing IP addresses is turned on." Relay 정규화 코드의 읽기(요약본, 원문 직접 정독 아님)도 같다: geo 조회는 SDK가 IP를 보냈는지, `infer_ip_address`가 꺼졌는지와 무관하게 연결 IP를 받는다.
- 따라서 "Prevent Storing of IP Addresses"는 IP 주소 필드만 지우고 geo는 남긴다. Data Scrubber·Default Scrubbers도 geo와 무관하다.

**이 코드로 해결되지 않는다.** 연결 주소는 SDK가 지정할 수 없고, 허용 목록은 SDK가 보내는 이벤트만 정한다. 이 저장소의 시험은 "SDK가 geo·IP를 보내지 않는다"까지만 증명하며, 서버가 geo를 저장하지 않는다는 것은 증명하지 못한다. 이 줄은 Sentry 프로젝트(또는 조직) 설정으로만 닫힌다.

**요구되는 Sentry 설정(코드 밖, 운영자 몫):** 프로젝트(Settings → Projects → 프로젝트 → Security & Privacy → Data Scrubbing)에 Advanced Data Scrubbing 규칙을 추가한다.

```text
[Remove] [Anything] from [$user.geo.**]
```

- "Prevent Storing of IP Addresses"는 그대로 켠다(IP 필드용; geo는 위 규칙이 맡는다).
- 조직 수준 규칙이 있으면 프로젝트 설정보다 우선한다.
- 규칙 추가 **전**에 저장된 이벤트의 geo가 지워지는지는 확인하지 못했다. 필요하면 해당 이벤트를 Sentry에서 삭제해야 할 수 있다.
- 규칙을 켠 뒤 `scripts/sentry_smoke.py --send`로 새 이벤트를 만들어 이벤트 JSON에 `user.geo`가 없는지 직접 확인한다. 이것이 유일한 검증이다.

설정이 없으면 이벤트마다 이 서버의 대략적 위치(도시 단위)가 Sentry에 저장된다. 사용자 위치가 아니라 서버 위치이지만, 제3자 저장 항목이므로 A-4에서 확인한다.

---

# 4. 기존 canonical 문서와의 충돌 점검

대조한 문서: `docs/product/System-Architecture.md`(§3, §27, §31–§32, §42), `docs/product/NFR.md`(NFR-O01–O03, NFR-S04–S05, NFR-U03, §15), `docs/product/prd.md`(Observability, 후속 결정 목록), `AGENTS.md`(§2).

| 문서 | 내용 | 판정 |
|---|---|---|
| System-Architecture §42 | `Observability Stack`을 v1에서 **의도적으로 확정하지 않는** 항목으로 나열 | **범위가 겹친다.** 이 ADR은 스택 전체가 아닌 *오류 보고 한 가지*만 정한다(§1). §42는 다른 항목(Relational DB)에 대해 ADR이 Accepted된 뒤 그 범위만 확정으로 주석을 단 선례가 있다. **이 ADR이 Proposed인 동안 §42를 수정하지 않았다.** Accepted 시 같은 방식의 범위 한정 주석(오류 보고만 확정, 지표·트레이싱·로그는 미확정)을 §42에 더하는 것이 필요하다. 그 수정은 canonical 문서 소유자의 승인 사항이다(A-3). |
| NFR §15 / prd "후속 기술 설계(ADR 등)에서 결정" | Observability 제품은 ADR에서 결정 | 충돌 없음. 이 문서가 그 절차다. |
| System-Architecture §27 | Observability View는 Logging/Observability Mapper가 AIExecutionResult에서 조합 | 충돌 없음. 이 ADR은 §27의 구조화 로그를 바꾸지 않고, AI 실행 결과 필드를 보내지 않는다. |
| NFR-O02 (시각·요청 식별·Component·오류 종류·처리 결과) | 오류 기록 최소 필드 | 시각, `request_id`, 예외 타입, level은 있다. `component`는 `SystemFailure`에만 있고 처리되지 않은 예외에는 없다 — 기존 로그도 그 경우 같다. **갭이 아니라 기존 동작과 동일**함을 확인했다. |
| NFR-S05, NFR-S04 | 로그에 secret 금지, secret은 환경에 | 이벤트에 메시지·헤더·본문·변수가 없고 DSN은 환경변수다. 충족. |
| NFR-U03 | 사용자에게 내부 정보·스택 비노출 | 응답이 같음을 시험이 고정. 충족. |
| `dask.log` 독스트링 "스택 프레임이 운영 로그에 필요 없다" | 운영 로그는 프레임 없이 타입·메시지 | Sentry 이벤트는 반대로 **프레임은 있고 메시지는 없다.** 두 채널이 서로 다른 절반을 가진다. 충돌이 아니라 의도된 분리이며 독스트링에 적었다. |
| AGENTS.md §2 modular monolith | 서비스 분리·분산 배포 금지 | 프로세스 경계는 늘지 않는다. 단, 이 프로세스에서 **제3자로 나가는 HTTPS**가 생긴다. 켜지 않으면 없다. |
| `dask.log` 독스트링 "관측 벤더가 선택되지 않았다" | 코드 주석 | 수정했다: 선택적 오류 보고가 있고 ADR-018이 Proposed임을 적었다. |

판정: **차단하는 충돌은 없다.** 한 건의 후속 조치(§42 주석)가 있고 그것은 Accepted 이후의 일이다.

---

# 5. 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 제거 목록(denylist)으로 `before_send`에서 키 삭제 | SDK가 필드를 더하면 조용히 샌다. `X-Owner-Id` 같은 도메인 헤더는 SDK가 모른다. |
| 예외 메시지를 정규식으로 마스킹 | 누락이 없다는 보장이 불가능. 질문 문장은 패턴이 없다. |
| `LoggingIntegration` 유지 | 핸들러가 이미 잡은 오류가 중복 보고되고, 로그의 `extra`가 이벤트로 간다. |
| 개발용 공개 엔드포인트(`/debug/sentry`) | 운영 서버에 오류를 일으키는 공개 경로. 요구사항이 금지. |
| 자체 호스팅 Sentry | 운영 부담. 이 ADR의 결정 사항이 아니며 DSN만 바꾸면 되는 구조라 후속 결정을 막지 않는다. |
| 잘못된 DSN에서 기동 거부 | 모니터링 오타가 서비스 중단이 된다(§3.8). |

---

# 6. 검증 기록 (2026-10-20)

`tests_app/test_observability.py`(표식 문자열을 질문·본문·헤더·쿠키·예외 메시지(체인 전체)·지역변수·DB URL에 심고 직렬화된 이벤트 전체에서 검색):

- 처리되지 않은 예외 1건, `SystemFailure` 1건씩 정확히. 4xx·404·405는 0건.
- `__cause__` 체인은 별도 예외 항목으로 도착해 각각 `[redacted]`. `__context__` 체인도 직접 캡처로 확인. HTTP 경로에서는 SDK가 `ExceptionGroup`으로 감싸 `__context__`를 따라가지 않는 경우가 있었다(SDK 쪽 동작, 이벤트에는 메시지가 없음을 확인).
- 그룹핑: 메시지만 다른 같은 지점의 오류는 같은 (타입, 모듈, 프레임의 module·function·lineno) 키, 다른 지점·다른 타입은 다른 키. 스택 프레임이 이벤트에 있음을 확인. **이것은 Sentry 서버의 해시를 재현한 것이 아니다** — 해시에 쓰이는 입력이 보존됨을 보인 것이다(§7).
- 초기화 단계: 스토어 구성 실패·어셈블리 첫 단계 실패가 `phase=startup`으로 보고되고 메시지 없음. `load_settings` 실패는 보고되지 않음(설계된 한계).
- 변조 시험: 스크러버를 항등 함수로 바꾸면 11건이 실패한다 — 누출 시험이 실제로 누출을 잡는다.
- 보고를 켠 앱과 끈 앱의 응답(상태, 본문, 헤더 집합)이 같다.

추가 기록 (2026-10-21, `user.geo` 점검):

- **기존 시험의 공백:** "sessions 없음"을 주장하던 시험은 `flush()` 전에 단언했고, 세션 집계는 flush 때만 transport에 도달하므로 아무것도 증명하지 못했다. 실제로 요청마다 `sessions` envelope이 나가고 있었다(§3.1). 수정 전 새 시험을 먼저 돌려 9건이 실패함을 확인한 뒤 `auto_session_tracking=False`를 적용했다.
- 시험 transport는 이제 envelope **헤더와 직렬화된 전체 바이트**를 보관하고, 모든 읽기 전에 `sentry_sdk.flush()`를 한다. 헤더 키는 `event_id`·`sent_at`의 부분집합이어야 한다(새 헤더가 생기면 시험이 실패한다).
- 표식 시험: 스코프의 `user`(id·email·ip_address·geo), 연결 주소, `X-Forwarded-For`/`X-Real-IP`/`Forwarded`, `request.env.REMOTE_ADDR`, `contexts.geo`에 표식을 심고 flush 뒤 전체 바이트에서 검색한다. 대조군: `before_send` 입력에 `user` 표식이 실제로 도달함을 같은 시험이 확인하므로 빈 결과가 "볼 수 없어서"가 아니다.
- 유지: 같은 envelope에서 `request_id` 태그, 예외 타입(체인), 프레임 함수·줄 번호가 남음을 확인하고, 호출자 주소·헤더·본문이 달라도 그룹핑 키가 같고 `request_id`만 다름을 확인한다.
- 변조 시험(저장소 밖 플러그인으로 메모리에서만 변조): 스크러버를 항등 함수로 바꾸면 14건, `user`를 허용 목록에 더하면 3건, 세션을 다시 켜면 9건이 실패한다.
- **`user.geo` 서버 측 제거 — 개발 프로젝트에서 확인 (2026-10-21, 운영자 보고):** 개발 Sentry 프로젝트에 §3.11의 Advanced Data Scrubbing 규칙 `[Remove][Anything] from [$user.geo.**]`을 설정했다. 그 뒤 받은 새 이벤트에서 (1) 화면의 Geography 항목이 사라졌고, (2) 최신 이벤트의 **JSON에서 `user.geo`의 모든 값이 `null`**이며 `_meta`에 스크러빙 기록이 있음을 확인했다. 키가 없어진 것이 아니라 **값이 `null`로 대체된 형태**다. 이 저장소의 작업자는 Sentry 프로젝트에 접근하지 않았고 JSON을 직접 보지 못했다(보고를 받은 것이다).
- **아직 확인하지 않은 것:** (1) 위 JSON 확인은 `user.geo`만 다룬다. `user.ip_address`와 그 밖의 `user` 내용은 이 확인의 보고에 포함되지 않았다(최초로 받은 이벤트 JSON에는 원본 IP·사용자 ID가 없었다는 보고만 있다). (2) 규칙 설정 *이전*에 저장된 이벤트의 geo가 남아 있는지. (3) 조직 수준 규칙의 우선순위. (4) **운영 프로젝트** — 규칙이 프로젝트 수준이면 따로 설정·확인해야 하며 아직 하지 않았다. 그래서 A-4는 닫히지 않았다.
- 정적 검사: `ruff`와 `mypy`는 실행하지 못했다. 이 저장소는 둘을 의존성(`pyproject.toml`, `uv.lock`)이나 설정으로 선언하지 않고 `.venv`에도 없으며, 이번 작업에서 설치하지 않았다(검사 도구를 새로 도입하는 것은 이 변경의 범위 밖). 대신 `python -m compileall`로 변경한 세 파이썬 파일(`src/dask/observability.py`, `tests_app/test_observability.py`, `scripts/sentry_smoke.py`)이 구문 오류 없이 컴파일됨을 확인했다. 이것은 린트·타입 검사의 대체가 아니다.
- 전체 시험: 변경 후 첫 실행에서 `tests_app/test_runtime_composition.py::test_a_provider_failure_is_a_system_error_not_insufficient_evidence` 1건이 실패했다(4095 passed, 1 failed, 413 skipped). 실패 메시지를 저장하지 못했고 원인은 **확인하지 못했다.** 단독 실행, 전체 재실행 2회(4096 passed, 413 skipped), 관측성 시험과 함께 6회 실행에서 재현되지 않았다. 그 시험 파일에는 Sentry 참조가 없으나 변경과 무관하다고 단정하지 않는다.

---

# 7. 남은 위험과 재평가 조건

- **서버 그룹핑은 로컬에서 증명되지 않는다.** 실제 Sentry에서 이슈 제목이 `ExceptionGroup`이 아니라 실제 예외로 보이는지, 요청마다 새 이슈가 만들어지지 않는지 확인해야 한다(§8 A-1).
- 메시지 제거로 진단이 느려진다. 반복되는 오류에서 메시지가 꼭 필요하다는 증거가 쌓이면 *특정 예외 클래스*의 정적 메시지만 허용 목록에 올리는 것을 검토한다(전체 해제는 아님).
- 소스 텍스트(`context_line`)를 보내지 않는다(PR #73 리뷰, 개인정보 우선). 대가: 프레임이 파일·함수·줄 번호로만 식별되므로 코드 수정으로 줄이 이동하면 같은 오류도 새 이슈로 갈라질 수 있다. Sentry 서버가 소스 줄 없이 어떤 입력으로 해시를 만드는지는 로컬에서 확인하지 못했다 — 실제 Sentry에서 확인할 항목이다(§8 A-1). 배포마다 이슈가 갈라지면 재검토한다.
- `os._exit`로 끝나는 락 상실 경로, `SIGKILL`/OOM, 게이트 응답 500은 보고되지 않는다(README 표).
- Sentry SDK minor 업그레이드는 이벤트 모양을 바꿀 수 있다. 시험이 잡는다.
- 데이터가 제3자로 나간다. 지역·보관 기간·접근 권한은 Sentry 프로젝트 설정의 몫이고 코드가 보장하지 않는다.
- **`user.geo`는 서버 측 생성이다(§3.11).** 코드는 막지 못한다. Advanced Data Scrubbing 규칙 `[Remove][Anything] from [$user.geo.**]`가 프로젝트(또는 조직)에 없으면 이벤트마다 연결 주소 기반의 도시 단위 위치가 저장된다. 개발 프로젝트에는 규칙이 설정되었고 최신 이벤트 JSON에서 `user.geo`의 모든 값이 `null`, `_meta`에 스크러빙 기록이 있다(§6, 운영자 보고). **운영 프로젝트는 미확인**이다. 규칙 이전에 저장된 이벤트는 따로 지워야 할 수 있다(미확인). 조직 수준 규칙이 프로젝트 규칙보다 우선하므로 조직 설정이 바뀌면 다시 확인한다. 규칙이 프로젝트 수준이면 운영 프로젝트에는 따로 설정하고 확인해야 한다(조직 수준 규칙이면 적용 범위를 확인한다).
- Sentry 서버 쪽에서 새 필드를 만들 수 있다(geo가 그 예). SDK 시험은 서버가 더하는 것을 보지 못한다. 서버가 더하는 필드는 새 이벤트 JSON을 읽어 확인하는 수밖에 없다(A-4).
- 세션을 끄면 release health 지표를 잃는다. 필요해지면 별도 결정으로 다룬다(§3.1).

---

# 8. 승인 항목

상태 (2026-10-21): **A-1~A-4 모두 Open.** ADR은 Proposed로 유지한 채 PR #73을 병합하기로 운영자가 정했다. 병합은 코드와 시험을 들여오는 것이며 Accepted 전환도, 운영 활성화도 아니다. 기본값이 꺼짐이므로 DSN이 없는 한 아무것도 전송되지 않는다.

- **A-1** Sentry 조직/프로젝트와 데이터 지역·보관 기간의 선택, 개발 프로젝트에서 `scripts/sentry_smoke.py --send` 확인. **상태: 미충족(부분).** 개발 프로젝트가 있고 `RuntimeError`·`SystemFailure` 이벤트의 수신·그룹핑·메시지 `[redacted]`가 확인되었다(운영자 보고). **결정되지 않음:** 데이터 지역, 보관 기간(둘 다 선택의 기록이 저장소에 없다). 확인 기록 없음: 위 수신이 `sentry_smoke.py --send`로 만든 이벤트였는지, 줄 이동이 이슈를 쪼개지 않는지.
- **A-2** 운영 DSN의 발급과 `/etc/dask/dask.env` 반영(별도 승인; 값은 저장소에 두지 않는다). **상태: 미충족.** 발급하지 않았다. 정해진 것은 "`/etc/dask/dask.env`에만 둔다"까지이며, 운영/개발 프로젝트 분리 여부, 발급 주체, DSN 교체 절차, 이벤트 폭주 대비 쿼터, Sentry 멤버 접근 권한은 **결정되지 않았다.**
- **A-3** 이 ADR의 Accepted 전환, 그리고 System-Architecture §42에 범위 한정 주석 추가(canonical 문서 소유자 승인). **상태: 미충족.** 전환하지 않았고 §42는 수정하지 않았다(Observability Stack은 §42에서 열린 결정 그대로).
- **A-4** Sentry 프로젝트(또는 조직)에 §3.11의 `$user.geo.**` 제거 규칙과 "Prevent Storing of IP Addresses"를 설정하고, `sentry_smoke.py --send`로 만든 새 이벤트 JSON에 `user.geo`·IP가 없음을 확인. 운영 DSN 발급(A-2) 전에 개발 프로젝트에서 먼저 확인한다. 이 설정은 운영자가 하며 저장소 코드로 대신할 수 없다. **상태: 부분 충족(개발 프로젝트의 `user.geo`는 확인됨).** 개발 프로젝트에 규칙 설정, 새 이벤트 화면에서 Geography 사라짐, 최신 이벤트 JSON에서 `user.geo`의 모든 값이 `null`이고 `_meta`에 스크러빙 기록(운영자 보고). **남은 것:** 다른 `user` 필드(`ip_address` 등)의 확인, 규칙 이전 이벤트, 조직 규칙 우선순위, 운영 프로젝트의 규칙 설정과 확인.

---

# 9. 구현 요약

`src/dask/observability.py`(신규), `composition_root/config.py`(`sentry_dsn`), `api/app.py`(두 팩토리), `api/errors.py`(한 줄), `api/middleware.py`(한 줄), `log.py`(독스트링), `scripts/sentry_smoke.py`, `tests_app/test_observability.py`, `deploy/dask.env.example`, `deploy/README.md`, `pyproject.toml`/`uv.lock`.
