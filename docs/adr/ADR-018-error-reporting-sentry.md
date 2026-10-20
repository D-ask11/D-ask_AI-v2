# ADR-018 — Error Reporting with Sentry (M9 Observability)

# 1. Status

```
Decision status: Proposed (2026-10-20). 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: M9에서 구현·테스트했다(§9). 기본값은 꺼짐(`DASK_SENTRY_DSN` 미설정)이며, 켜기 전에는 아무것도 전송하지 않는다.
Production activation: 허가되지 않았다. 실제 Sentry 프로젝트와 DSN 발급, 데이터 보관·지역 검토는 이 문서 밖의 결정이다(§8 A-1, A-2).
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

트레이싱·프로파일링·로그 전달·breadcrumb는 켜지 않는다(`traces_sample_rate`/`profiles_sample_rate`/`profile_session_sample_rate`는 `None`, `enable_logs=False`, `max_breadcrumbs=0`, transaction은 `before_send_transaction`이 버린다). Session Replay는 Python SDK에 없고 다루지 않는다. 시험이 이 옵션 값들과 "전송된 항목이 `event`뿐"임을 고정한다.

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

---

# 7. 남은 위험과 재평가 조건

- **서버 그룹핑은 로컬에서 증명되지 않는다.** 실제 Sentry에서 이슈 제목이 `ExceptionGroup`이 아니라 실제 예외로 보이는지, 요청마다 새 이슈가 만들어지지 않는지 확인해야 한다(§8 A-1).
- 메시지 제거로 진단이 느려진다. 반복되는 오류에서 메시지가 꼭 필요하다는 증거가 쌓이면 *특정 예외 클래스*의 정적 메시지만 허용 목록에 올리는 것을 검토한다(전체 해제는 아님).
- 소스 텍스트(`context_line`)를 보내지 않는다(PR #73 리뷰, 개인정보 우선). 대가: 프레임이 파일·함수·줄 번호로만 식별되므로 코드 수정으로 줄이 이동하면 같은 오류도 새 이슈로 갈라질 수 있다. Sentry 서버가 소스 줄 없이 어떤 입력으로 해시를 만드는지는 로컬에서 확인하지 못했다 — 실제 Sentry에서 확인할 항목이다(§8 A-1). 배포마다 이슈가 갈라지면 재검토한다.
- `os._exit`로 끝나는 락 상실 경로, `SIGKILL`/OOM, 게이트 응답 500은 보고되지 않는다(README 표).
- Sentry SDK minor 업그레이드는 이벤트 모양을 바꿀 수 있다. 시험이 잡는다.
- 데이터가 제3자로 나간다. 지역·보관 기간·접근 권한은 Sentry 프로젝트 설정의 몫이고 코드가 보장하지 않는다.

---

# 8. 승인 항목

- **A-1** Sentry 조직/프로젝트와 데이터 지역·보관 기간의 선택, 개발 프로젝트에서 `scripts/sentry_smoke.py --send` 확인.
- **A-2** 운영 DSN의 발급과 `/etc/dask/dask.env` 반영(별도 승인; 값은 저장소에 두지 않는다).
- **A-3** 이 ADR의 Accepted 전환, 그리고 System-Architecture §42에 범위 한정 주석 추가(canonical 문서 소유자 승인).

---

# 9. 구현 요약

`src/dask/observability.py`(신규), `composition_root/config.py`(`sentry_dsn`), `api/app.py`(두 팩토리), `api/errors.py`(한 줄), `api/middleware.py`(한 줄), `log.py`(독스트링), `scripts/sentry_smoke.py`, `tests_app/test_observability.py`, `deploy/dask.env.example`, `deploy/README.md`, `pyproject.toml`/`uv.lock`.
