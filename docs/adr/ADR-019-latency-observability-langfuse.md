# ADR-019 — Latency Observability with Langfuse (M10)

# 1. Status

```
Decision status: **Deferred** (2026-10-22, 사용자 결정). Langfuse 도입을 보류한다. 폐기(Rejected)가 아니다. 근거와 재개 조건은 §11, 대신 진행하는 경량 계측은 ADR-020(Proposed)이 소유한다.
Previous status (이 문서 본문의 기준, 삭제하지 않음): Draft (r2, 2026-10-22). 검토 전. Proposed로 올리지 않았다. 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: 없음. 이 문서, PoC 계획(docs/proposals/m10-2-langfuse-poc-plan.md), PoC 결과(docs/proposals/m10-3-langfuse-poc-results.md), 재검증 계획(docs/proposals/m10-3-5-perf-revalidation-plan.md)만 있다. 저장소 코드·의존성·설정은 바뀌지 않았다.
Production activation: 허가되지 않았다. Langfuse Cloud로의 외부 전송은 승인 전까지 금지한다(§8 L-1).
```

- 번호: ADR-019. ADR-001~014, 016~018이 `origin/main`에 있고 ADR-015는 ADR-014가 예약한 번호다.
- 범위: **RAG 답변과 Structured Lookup 답변의 지연(E2E, Retrieval, Generation)과 오류, Provider가 제공한 토큰 사용량을 Langfuse로 관측하는 방법, 그리고 절대 보내지 않는 것.** 대상 endpoint는 `POST /api/v1/chat` 하나다.
- 범위 밖: TTFT와 스트리밍(§3.2), 프롬프트·응답·근거 본문 관측, 평가·스코어·데이터셋·프롬프트 관리, Langfuse self-host, 그 밖의 endpoint, 알림 정책, Sentry의 오류 보고(ADR-018 소유).
- 소유 관계: ADR-018은 바꾸지 않는다. 단 §3.11의 한 줄 변경(L-4)을 요구한다.
- 이름 주의: corpus-manifest-spec의 `M10`(Raw Source Integrity 검증 규칙)과 무관하다. 이 문서의 M10은 관측성 마일스톤이며 하위 단계 번호(M10-2~7)는 저장소에 정의가 없다.

표기: **[검증-실측]** 이 호스트에서 설치된 코드/SDK를 실행해 확인(M10-3 PoC, 증거 `~/.cache/dask-m10-3-poc/evidence/`) · **[검증-소스]** 공식 소스를 읽어 확인(실행하지 않음) · **[검증-저장소]** 이 저장소를 읽어 확인 · **[미검증]** · **[제안]** · **[승인필요]**.

## 1.1 개정 이력 (r1 → r2)

r1(2026-10-21)은 소스 읽기와 문서에 기반했다. M10-3 오프라인 PoC(2026-10-22, 66건 증거)가 아래를 바꿨다. r1 원문은 저장소 밖(`~/.cache/dask-m10-3-poc/ADR-019-r1.md`)에 보존했다.

| # | r1의 서술 | r2의 정정 | 근거 |
|---|---|---|---|
| 1 | 요청당 단계별 SDK span(약 8개: contextualize, retrieve, sufficiency, generate, llm 등) | **루트 span 1개 + LLM generation 중심(flat)**. 단계 시간은 루트 속성 | P-13: 전체 span 설계 p50 +4.4 ms·p99 +23 ms, flat p50 +1.6 ms·p99 +2 ms (§3.1, §3.9) |
| 2 | 자식 span에 `trace_context`+`parent_span_id` 명시 전달 | 자식은 **암묵 전파**, 루트만 명시 `trace_context` | P-10: 암묵 650/650 올바른 중첩, 명시 550개 납작해짐 |
| 3 | F11 "내보내기 예외는 재시도 없이 배치를 버린다" | exporter(OTel 1.45.1)는 **일시 오류를 재시도**(약 1초 간격, 429 `Retry-After` 준수)한 뒤 폐기 | P-09 로그: `Transient error … retrying in 1.00s` |
| 4 | F12 "`shutdown`은 worker를 최대 30초 join" | 응답 없는 수신기에서 `shutdown`은 **약 5.0초**(Langfuse `timeout` 기본 5초가 상한) | P-11 |
| 5 | F8 "SDK는 resource에 `langfuse.environment`/`langfuse.release`를 넣는다" | **자체 provider를 쓰면 `langfuse.environment`는 resource가 아니라 span 속성**이다. resource는 우리가 명시 생성해야 한다 | P-01, P-08 |
| 6 | §3.6-9 환경변수는 "경고" | 위험 변수 6종은 **활성화 거부** | P-08 |
| 7 | §3.8.3 종료는 "lifespan 콜백에서 flush"를 권고 | uvicorn은 SIGTERM에 신호로 종료(−15)해 **`atexit`가 실행되지 않는다**. lifespan 콜백 flush가 **필수** | P-11: 콜백 없음 → 정상 수신기에서도 0 span 전달 |
| 8 | §2.4 Sentry 헤더가 Langfuse 요청에 실릴 것이라는 **추론** | 실제 exporter 요청 헤더에서 **실측 확정**, 차단은 필수 | P-03 |
| 9 | §3.8.2 GIL 위험은 "export 스레드가 요청을 흔들 수 있다"(미측정) | 오버헤드는 **요청 경로의 span 생성**에서 나온다. 마스크·내보내기·샘플링 제거로 줄지 않음 | P-13 분해 |
| 10 | 오버헤드 예산(p50 ≤ 1 ms, p95 ≤ 3 ms, 동시성 32 p95 ≤ +5%)을 제안 | **수치 예산을 철회**. 후보 비교와 결정 절차만 둔다(§3.12) | M10-3.5 |
| 11 | outcome은 "예외 → SYSTEM_FAILURE" 단일 | `SystemFailure`만 `SYSTEM_FAILURE`, 도메인 요청 오류는 `REQUEST_ERROR`, 비-`Exception`은 `CANCELLED` | P-07 |
| 12 | 마스크를 예외 메시지의 2차 벽으로 기대 | 마스크는 **속성만** 본다. 이벤트·상태 설명은 구조 규칙으로만 막는다 | P-05 대조군 |

---

# 2. Context

## 2.1 사용자 확정 결정 (2026-10-21)

| ID | 결정 |
|---|---|
| D1 | TTFT는 스트리밍 미구현으로 N/A. 스트리밍 구현은 범위 밖. |
| D2 | Langfuse Cloud, 메타데이터 전용 PoC 우선. 외부 전송 승인 전에는 실제 사용자 데이터 전송 금지. |
| D3 | Provider가 제공하는 토큰 사용량만 수집. 프롬프트/응답 본문 수집 금지. |
| D4 | 서버가 생성하고 검증한 Request ID를 연결 키로 사용. `owner_id`, `conversation_id`, 원문 질문 등은 제외. |
| D5 | RAG와 Structured Lookup의 E2E, Retrieval, Generation, 오류 관측만 구현 대상. |

## 2.2 저장소 사실 [검증-저장소] (`origin/main` = `c21d5bb`, HEAD와 트리 동일)

- `/chat`은 일반 `def` 핸들러(스레드풀)가 `ChatUseCase.ask`를 호출하고 `ChatResponse` 하나를 반환한다(`api/v1/router.py:233-258`). 스트리밍은 코드·계약 어디에도 없다(API 명세 §2.2, `LLMPort`에 `stream` 부재, 어댑터는 `responses.create`를 스트림 없이 호출 `openai_responses.py:196`).
- 요청 id: `RequestCorrelationMiddleware`가 `uuid4().hex`를 서버에서 생성하고 인바운드 헤더를 신뢰하지 않는다(`api/middleware.py:1-9, 35`). `ContextVar`에 바인딩, `X-Request-ID`로 노출. 로그 `duration_ms`는 같은 미들웨어의 `perf_counter`(`:43, :54, :67`).
- 미들웨어 순서(바깥→안): `InFlightMiddleware`(**`serving_gate`가 있을 때만**, 즉 PostgreSQL 저장소일 때 — `api/serving.py:107-109`) → `RequestCorrelationMiddleware`(`app.py:293`) → `ServingGateMiddleware`(`:292`) → CORS(`:280`) → `PublicAccessMiddleware`(`:274`).
- 파이프라인 구성요소는 `build_stack`이 `AIPipeline(...)`에 주입한다(`wiring.py:752-766`). 맥락화와 생성은 **같은 `llm` 인스턴스**를 공유한다(`:717`, `:758`). `ChatUseCase`는 `build_chat_use_case`(`:437-463`)가 만들어 `app.state.chat`으로 주입, 구조화 경로는 `StructuredAnswerPort`(`:462`).
- 시험이 `stack.retrieval`/`stack.generation`/`stack.pipeline`의 **실제 클래스**를 단정하고(`tests_app/test_wiring.py:178-179`, `test_semester_mismatch_screen.py:488`) 평가 스크립트가 그 객체를 직접 쓴다. 계측 래퍼는 `stack`의 필드를 바꾸지 않고 `AIPipeline`/`ChatUseCase`에 넣는 사본에만 둔다.
- `OpenAIResponsesLLM.generate`는 응답 텍스트 `str`만 반환하고 `response.usage`는 버린다(`:225-259`).
- 클라이언트 연결 종료 처리 코드가 없다. `chat`은 sync `def`라 스레드 실행은 중단되지 않고 답은 저장된다.
- 운영 저장소는 현재 in-process(메모리)이고 재시작하면 대화가 사라진다(`deploy/README.md`). **재시작이 곧 데이터 손실**이라 "끄고 재시작" 롤백은 비싸다(§3.8.4).
- 외부 서비스 키는 `Settings` 필드가 아니라 환경에서 SDK가 읽는다(`OPENAI_API_KEY` 선례). `DASK_SENTRY_DSN`은 `repr`에서 제외된 필드(`config.py:534`).
- `uv.lock`에 `opentelemetry-*`가 없다. 설치된 Sentry SDK는 2.72.0.

## 2.3 Langfuse / OpenTelemetry 사실 (Python SDK 5.0.4, OTel 1.45.1)

> PyPI 5.0.4와 OTel 1.45.1을 격리 venv(`/tmp/m10-3-poc/venv`)에 설치해 실행했다(저장소 `.venv`·`pyproject.toml`·`uv.lock` 불변). 요구: Python `>=3.11,<4`, `opentelemetry-{api,sdk,exporter-otlp-proto-http} >=1.45.0,<2`. GitHub 소스 읽기와 설치본 동작이 어긋난 곳은 **설치본(실측)을 따랐다.**

| # | 사실 | 등급 |
|---|---|---|
| F1 | `tracer_provider`를 넘기지 않으면 전역이 미설정(`ProxyTracerProvider`)일 때 SDK가 `TracerProvider`를 **만들어 전역 등록**한다. 넘기면 전역에 아무것도 설정하지 않는다. | 검증-실측 (P-01) |
| F2 | Sentry 2.72.0 기본 통합에 OTel이 없고, 전역 provider/textmap을 설정하는 것은 `OpenTelemetryIntegration`(deprecated)과 `OTLPIntegration`뿐이다. D-ask는 둘 다 쓰지 않는다. 저장소 `test_observability.py` 35개는 Langfuse 초기화+span 지속 생성 상태에서도 통과한다. | 검증-실측 (P-02) |
| F3 | `@observe`의 입출력 캡처 기본은 켜짐이다(`LANGFUSE_OBSERVE_DECORATOR_IO_CAPTURE_ENABLED`가 `false`/`0`이 아니면). 명시 `capture_*=False`나 환경변수 `false`로 끌 수 있다. | 검증-실측 (P-04) |
| F4 | 컨텍스트 매니저 `start_as_current_observation`은 입출력을 자동 캡처하지 않는다. `usage_details`는 **generation 타입에서만** 내보내지고 span 타입에서는 조용히 무시된다. | 검증-실측 (P-04, P-16) |
| F5 | 예외가 SDK 컨텍스트 매니저를 통과하면 OTel 기본값(`record_exception=True`, `set_status_on_exception=True`)으로 span 이벤트 `exception`에 `exception.message`·`exception.stacktrace`가, 상태 설명에 `"<Type>: <message>"`가 기록되어 **전송된다**. `Exception`만 기록되고 `CancelledError`·`KeyboardInterrupt`는 기록되지 않는다. | 검증-실측 (P-05 대조군) |
| F6 | `mask_otel_spans`는 span **속성만** 검사·수정한다. 이벤트·상태·링크·이름·resource는 건드리지 않는다. 마스크를 켜도 F5의 누출은 그대로다. | 검증-실측 (P-05, P-06) |
| F7 | 마스크가 `None`을 반환하면 모든 span이 통과(**fail-open**). 예외/잘못된 결과면 배치 전체 폐기(fail-closed). 잘못된 patch 하나는 그 span만 폐기. 마스크의 예외 **메시지는 Langfuse 로그에 그대로 기록**된다(`error='…'`). | 검증-실측 (P-06) |
| F8 | resource는 마스크가 읽을 수만 있다. 자체 provider를 쓰면 `langfuse.environment`는 resource가 아니라 **span 속성**으로 붙고, resource에는 `telemetry.sdk.*`·`service.name=unknown_service:python`·무작위 `service.instance.id`가 기본으로 들어간다. 기본 생성(`Resource.create`)은 `OTEL_RESOURCE_ATTRIBUTES`·`OTEL_SERVICE_NAME`을 합쳐 **그대로 전송**한다. 명시 `Resource({...})`는 환경변수를 합치지 않는다. | 검증-실측 (P-01, P-08) |
| F9 | `should_export_span`은 기본 필터를 대체한다. Langfuse tracer scope + 이름 허용 목록으로 쓴다. | 검증-소스 + 실측 (P-06 계열 사용) |
| F10 | OTLP 전송: `{base_url}/api/public/otel/v1/traces`, gzip, `Authorization: Basic base64(public:secret)`, `x-langfuse-sdk-*`. OTel 1.45.1 exporter는 **urllib3**(→`http.client`)를 쓴다. `OTEL_EXPORTER_OTLP_ENDPOINT`/`…_TRACES_ENDPOINT`는 SDK가 endpoint를 명시하므로 무시된다. | 검증-실측 (P-03, P-08) |
| F11 | `on_end`는 비차단이다. 큐 기본 2048, 가득 차면 `Queue full, dropping Span.` 경고 후 폐기한다. **exporter는 일시 오류(연결 거부·TLS·DNS·429)를 재시도**한다(약 1초 간격, 429 `Retry-After` 준수). 최종 실패는 `Failed to export spans batch …` 오류 로그 후 폐기. 응답 없는 수신기(hang)에서는 첫 배치 하나만 보내고 나머지는 큐 한도에서 폐기된다. 로그에는 호스트·경로만 있고 본문·키는 없다. | 검증-실측 (P-09) |
| F12 | `shutdown()`/`flush()`는 동기다. 응답 없는 수신기에서 `shutdown()`은 **약 5.0초**(Langfuse `timeout` 기본 5초) 뒤 반환한다. Langfuse는 `atexit`에 `shutdown`을 건다. 정상 종료의 종료 지연은 최대 약 5.9초. | 검증-실측 (P-11) |
| F13 | 키 누락·`tracing_enabled=False`·`LANGFUSE_TRACING_ENABLED=false`는 예외 없이 NoOp이다. 잘못된 URL도 생성자는 예외를 던지지 않는다. `Langfuse(...)`·`get_client()`·유휴 3초 동안 연결은 **0건**이고 첫 내보내기는 배치 타이머(약 5초) 뒤에 시작된다. 초기화 시 스레드가 4개 생긴다(`OtelBatchSpanRecordProcessor` 외 3개, 용도 미확인). | 검증-실측 (P-12, P-14) |
| F14 | `propagate_attributes(as_baggage=True)`는 값을 나가는 HTTP 요청으로 전파한다. `user_id`/`session_id`를 받는다. | 검증-소스 |
| F15 | `trace_context`의 trace id는 `^[0-9a-f]{32}$`여야 한다. `request_id`(`uuid4().hex`)가 곧 유효한 trace id이고 응답 `X-Request-ID`와 일치한다. | 검증-실측 (P-07, P-10) |
| F16 | Metrics API(`langfuse.api.metrics.metrics(query=…)`)의 존재는 문서로 확인했으나 p50 집계·latency measure 이름은 **확인하지 못했다**(Cloud 필요). | 미검증 |
| F17 | OpenAI `Response.usage`는 `Optional[ResponseUsage]`(`openai 2.54.0`)이다. 필드: `input_tokens`·`output_tokens`·`total_tokens`(int), `input_tokens_details`, `output_tokens_details`. 저장소가 고정한 `openai` 버전(`>=2.9,<3` 중 lock 값)에서의 확인은 **미검증**. | 검증-실측(2.54.0) / 일부 미검증 |
| F18 | 마스크는 타이머 구동 내보내기에서는 export 워커 스레드, 명시 `flush()`에서는 호출 스레드에서 실행된다. | 검증-실측 (P-06) |
| F19 | `sample_rate=0.0`은 CPU 비용을 줄이지 못한다(요청당 비용 동일). 마스크·내보내기·GC도 오버헤드의 주원인이 아니다. 비용은 요청 경로의 span 생성/갱신에서 나온다(단일 span ≈ 62 µs, 메타데이터 포함 래퍼 ≈ 112 µs; HTTP/스레드풀 경로에서는 같은 span이 약 6배로 증폭, 원인 미확인). | 검증-실측 (P-13) |
| F20 | uvicorn(0.34.3)은 SIGTERM을 받으면 정상 종료 절차 뒤 **신호로 종료(−15)** 하며 `atexit`가 실행되지 않는다. 종료 콜백 없이는 정상 수신기에서도 span이 전부 유실된다. lifespan 콜백의 제한 flush는 정상 수신기에서 0.02초, 응답 없는 수신기에서 5.01초였다. | 검증-실측 (P-11, 하네스는 `uvicorn.run`) |

## 2.4 상호작용: Sentry가 나가는 HTTP 요청에 추적 헤더를 붙인다 [검증-실측]

현재 `init_sentry` 설정(`traces_sample_rate=None`, `auto_enabling_integrations=False`)에서도 기본 통합 `StdlibIntegration`이 `http.client` 요청에 `sentry-trace`와 `baggage`를 붙인다. **실제 Langfuse exporter 요청**에서 수신기가 본 헤더: `sentry-trace: <trace>-<span>`, `baggage: sentry-trace_id=…,sentry-environment=<환경>`(저장소 `.venv`의 `http.client` 직접 요청에서는 `sentry-release=<git sha>`도 관찰). `sentry_sdk.init`에 `trace_propagation_targets=[]`를 더하면 두 헤더가 모두 사라진다(P-03.B). ADR-018의 "오류 외에는 나가지 않는다"와 어긋나므로 이 변경(L-4)은 Langfuse 활성화의 **선행 조건**이다.

---

# 3. Decision (Draft, r2)

## 3.1 무엇을 관측하나 — flat 구조

| 대상 | 내용 |
|---|---|
| Endpoint | `POST /api/v1/chat`만. `/health`, 대화 CRUD, 문서 API는 제외. |
| 경로 | RAG(`GROUNDED_ANSWER`, `INSUFFICIENT_EVIDENCE`)와 Structured Lookup(`STRUCTURED_ANSWER`, 미지원 안내). 재생·요청 거부·시스템 실패는 별도 outcome. |
| 지표 | E2E, Retrieval, Generation(stage), LLM 호출, 맥락화, 충분성, `pre_generation`, 구조화 처리 시간, 요청/오류 건수, Provider 제공 토큰 수. |
| 오류 | 단계, `component`, 예외 **클래스명**. 메시지는 보내지 않는다. |

**SDK 관측치(observation)는 요청당 최대 2~3개**다.

| 관측치 | 타입 | 만드는 곳 | 비고 |
|---|---|---|---|
| `dask.chat.request` | span (루트) | `RequestCorrelationMiddleware`의 `started` 직후 | trace id = `request_id`(명시 `trace_context`). 단계 시간·outcome·상태를 속성으로 보유 |
| `dask.llm.generate` | **generation** | 생성용 LLM 호출 래퍼 | 토큰 사용량(`usage_details`)을 싣는 유일한 이유. 루트의 자식(암묵 전파) |
| `dask.llm.contextualize` | generation | 맥락화 LLM 호출 래퍼 (후속 질문에서만 발생) | 토큰 수 수집이 필요할 때만. **포함 여부는 M10-3.5 재검증에서 비용을 보고 결정**(§3.12, 후보 C1b) |

단계(`retrieve`, `sufficiency`, `generate`, `contextualize`, `structured`) 시간은 **SDK span이 아니라 루트 속성**으로 기록한다. 각 단계 구성요소를 감싸는 얇은 타이머가 `perf_counter_ns`로 재서 요청별 상자(ContextVar)에 누적하고, 루트가 닫힐 때 한 번에 `update(metadata=…)`한다. 단계별 SDK span은 만들지 않는다(진단용 옵션으로 별도 승인 시에만).

**잃는 것**: Langfuse UI의 단계별 트리. 지표(E2E, 단계별 지연, 건수, 토큰)에는 영향이 없다.

## 3.2 TTFT는 정의하지 않는다 (D1)

스트리밍이 없으므로 어느 경로에도 첫 토큰이 없다. E2E를 TTFT로 대신 기록하지 않고 `completion_start_time`을 채우지 않는다. `pre_generation_ms`(요청 시작→생성용 LLM 호출 직전)를 기록하되 이름에 TTFT를 쓰지 않는다. Structured Lookup은 스트리밍이 생겨도 토큰이 없다.

## 3.3 배포 방식 (D2)

Langfuse Cloud, **메타데이터 전용**. 지역·계정·보존은 L-1에서 정한다. 외부 전송 승인 전에는 어떤 환경에서도 켜져서는 안 된다(§3.8.1). self-host는 이 ADR의 결정이 아니다(§5).

## 3.4 보내는 것과 보내지 않는 것 (D3, D4)

원칙: **허용 목록.** 보내는 필드는 이 표뿐이다.

허용 (모두 코드값·숫자·시간):

| 키 | 값 | 붙는 곳 |
|---|---|---|
| (trace id) | 서버 생성 `request_id` 그 자체 (§3.5) | trace |
| `request_id` | 같은 값 | 루트 |
| `route_kind` | `RAG` / `STRUCTURED` / `STRUCTURED_UNSUPPORTED` / `REPLAY` | 루트 |
| `outcome` | `GROUNDED_ANSWER` / `INSUFFICIENT_EVIDENCE` / `STRUCTURED_ANSWER` / `STRUCTURED_UNSUPPORTED` / `REPLAYED` / `REQUEST_ERROR` / `SYSTEM_FAILURE` / `CANCELLED` | 루트 |
| `http_status` | 정수 | 루트 |
| `duration_ms` | float, ms, 소수 3자리 (§3.9) | 루트 |
| `retrieval_ms`, `sufficiency_ms`, `generation_ms`, `llm_call_ms`, `contextualize_ms`, `structured_ms`, `pre_generation_ms` | float, ms, 소수 3자리. 실행된 단계만 | 루트 |
| `retrieval_mode`, `top_k`, `returned_count` | `DENSE`/`HYBRID`/`HYBRID_RERANK`, 정수 | 루트 |
| `evidence_status` | `SUFFICIENT`/`INSUFFICIENT` | 루트 |
| `llm_called` | bool | 루트 |
| `context_usage` | `NO_CONTEXT`/`CONTEXT_USED`/`IRRELEVANT_CONTEXT` | 루트 |
| `prompt_version`, `evidence_offered`, `evidence_cited` | 버전 문자열, 개수 | 루트 |
| `structured_kind`, `structured_status`, `structured_freshness`, `unsupported_reason` | 코드값 | 루트 |
| `component`, `error_type` | `FailedComponent` 값, 예외 클래스명 | 실패 시 루트 |
| `model` | 설정된 `generation_model` 문자열 | generation |
| `usage_details` | Provider가 준 `input`, `output`, (`total`) 정수만 (D3) | generation |
| `langfuse.environment` | `DASK_ENVIRONMENT`와 일치 | span 속성 |

금지 (어떤 형태로도):

| 데이터 | 이유 |
|---|---|
| 질문 원문, 맥락화된 질문, 대화 이력 | NFR-S05 · D4 |
| 프롬프트, 모델 응답, 답변 본문 | D3 · `store=False` 설계 |
| 검색된 chunk/문서 본문, 리랭커 입력 | 학교 문서 본문 |
| `owner_id`(`X-Owner-Id`) — 원문·해시 모두 | D4 · NFR-S02 |
| `conversation_id`, `turn_id`, `message_id` | D4 |
| `document_id`, `chunk_id`, 문서 제목 | 지연 분석에 불필요. 개수만 |
| 예외 **메시지**, 스택 트레이스, 상태 설명의 메시지 부분, `exception` 이벤트 | ADR-018 §3.3. F5 |
| API 키·bearer·DSN, 요청 헤더·쿠키·클라이언트 IP | NFR-S04 |
| 환경에서 온 resource 속성(`OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME`, 호스트명 등) | F8 |
| Sentry의 `sentry-trace`/`baggage` 헤더, 그 밖의 추가 HTTP 헤더 | §2.4, P-08 |
| 추정한 토큰 수, 캐시/추론 토큰, 비용(`cost_details`) | D3 |
| `user_id`, `session_id`, `tags`, 자유 입력 `release` | 쓰지 않는다 |

## 3.5 연결 키 (D4)

Langfuse trace id = `request_id` 그 자체다. 사용 전 `^[0-9a-f]{32}$`와 비영(non-zero)을 **검증하고, 맞지 않으면 그 요청은 추적하지 않는다**(fail-closed). 인바운드 `traceparent`/`X-Request-ID`는 받아들이지 않는다. Sentry와의 연결도 같은 `request_id` 태그가 맡는다. 100개 동시 요청에서 모든 응답 `X-Request-ID`가 trace id와 일치함을 실측했다(P-07, P-10).

## 3.6 SDK 사용 제약 (필수) — 정보 유출 차단 정책

1. **`@observe` 금지.** `langfuse.openai` 드롭인 래퍼·LangChain 콜백 등 자동 계측도 금지. 컨텍스트 매니저만 쓰고 `.update()`에는 §3.4 표의 키만 넘긴다. 배포 환경에 `LANGFUSE_OBSERVE_DECORATOR_IO_CAPTURE_ENABLED=false`를 두 번째 벽으로 명시한다(F3, P-04).
2. **자체 `TracerProvider`를 `tracer_provider=`로 넘긴다.** 전역 등록을 하지 않는다(F1).
3. **`Resource`는 명시 생성한다**(예: `Resource({"service.name": "dask"})`). `Resource.create`/기본 생성은 금지(F8: `OTEL_RESOURCE_ATTRIBUTES`·`OTEL_SERVICE_NAME` 누출). `environment`는 resource가 아니라 span 속성(`langfuse.environment`)으로 간다(F8).
4. **`propagate_attributes` 미사용.** `as_baggage=True`는 나가는 HTTP 요청에 값을 싣는다(F14).
5. **예외를 SDK 컨텍스트 매니저에 통과시키지 않는다**(F5, F6). 계측 래퍼는 본문 안에서 예외를 잡아 `error_type`/`component`/`outcome`만 기록하고, `status_message`에는 클래스명만 넣고, 컨텍스트 매니저를 **정상 종료한 뒤** 원래 예외를 그대로 다시 던진다. `BaseException`(`CancelledError` 포함)도 같은 방식으로 `CANCELLED`로 기록한다. 호출자에게 원래 객체·메시지·프레임이 보존됨을 실측했다(P-05 구조 규칙). **이 규칙이 예외 누출의 유일한 방어선**이다(마스크는 이벤트를 못 본다).
6. **`mask_otel_spans`는 속성 허용 목록이다.** 허용 키가 아닌 속성은 전부 `delete_attributes`로 삭제한다. **절대 `None`을 반환하지 않는다**(F7 fail-open). 마스크 안에서 데이터를 담은 예외를 던지지 않는다(F7: 메시지가 로그에 남음). 3000건 무작위 시험에서 위반 0(P-06).
7. **이벤트·상태 설명은 export 직전에 별도로 제거하지 않는다.** P-05 구조 규칙으로 이벤트가 0개임이 실측되었으므로 이벤트 제거용 `SpanExporter` 래퍼는 도입하지 않는다(기본 exporter의 압축·헤더를 우회하는 부작용 회피). 이 결정은 **회귀 시험이 이벤트 0·상태 설명=클래스명을 영구 단정하는 조건**에서만 유효하다(§9.3 S-3).
8. **`should_export_span`은 우리 span 이름 allowlist로 대체한다**(F9). 다른 OTel 계측 라이브러리를 설치하지 않는다.
9. **환경변수 위생 — 활성화 거부.** 활성화 시점에 `OTEL_*` 전체와 `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`(대소문자 무관)가 하나라도 있으면 **추적을 켜지 않고** 경고한다(변수 **이름만** 로그, 값은 쓰지 않음). 실측된 위험: `OTEL_RESOURCE_ATTRIBUTES`·`OTEL_SERVICE_NAME`(resource 누출), `OTEL_EXPORTER_OTLP_TRACES_HEADERS`(임의 헤더 추가), `OTEL_SDK_DISABLED`(조용한 비활성), `OTEL_BSP_*`(큐 축소), `*_PROXY`(내보내기가 프록시로 향함)(P-08). 무해로 확인된 것: `OTEL_EXPORTER_OTLP_ENDPOINT`·`…_TRACES_ENDPOINT`·압축 변수. 단순한 규칙(OTEL_* 전체 거부)을 택한 이유는 무해 목록이 SDK 버전에 따라 바뀔 수 있어서다.
10. **로그 위생**: `langfuse`, `opentelemetry` logger는 `WARNING` 이상만 남긴다. exporter 경고/오류 로그에는 호스트·경로만 있고 키·본문은 없음을 실측했다(P-09). 우리 마스크는 데이터를 담은 예외를 던지지 않는다(6번).
11. **Sentry 선행 조건**: `trace_propagation_targets=[]`(§3.11, L-4) 없이는 활성화하지 않는다.

## 3.7 토큰 사용량 수집 (D3)

Provider가 응답에 준 `usage`만 읽는다. 어댑터(`openai_responses.py`)가 `response.usage`를 **방어적으로** 읽어 좁은 `ContextVar`에 정수 3개(`input`, `output`, `total`)를 담고, 계측용 `LLMPort` 래퍼가 호출 직후 읽어 **generation** 관측치의 `usage_details`로 기록한다. 방어적 읽기 규칙(실측 P-16): `usage`가 `None`·속성 없음·문자열·음수·bool·일부만·접근 시 예외인 경우 모두 기록하지 않으며, 이때 `generate()`의 반환 텍스트와 제공자 실패(`SystemFailure`) 의미는 변하지 않는다. 캐시·추론 토큰은 기록하지 않는다. `LLMPort.generate -> str`(§18)은 바꾸지 않는다. 어댑터 코드 수정이므로 별도 승인이 필요하다(L-5). 미승인이면 토큰 수는 수집하지 않고(NFR-O03 "측정 가능한 경우"), 이 경우 generation 관측치도 만들 이유가 없어 루트 span 1개만 남는다(후보 C2).

## 3.8 실패 격리와 비활성화 정책

원칙: **관측은 채팅 요청의 성공 여부·응답 내용·응답 지연에 영향을 줄 수 없다.** ADR-018 §3.8과 같은 방향이다.

### 3.8.1 켜기 조건 (모두 만족해야 켜짐, 아니면 꺼짐 + 경고)

1. `DASK_LANGFUSE_ENABLED=true` (기본 `false`).
2. `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY`, `LANGFUSE_BASE_URL`이 환경에 있음(키는 `Settings` 필드·`repr`에 두지 않는다. NFR-S04).
3. 승인된 환경: L-1/L-7 승인 전에는 `DASK_ENVIRONMENT=production`이면 **꺼짐**(시작 거부가 아니라 꺼짐 + 경고 — 가용성 우선) [제안].
4. 선택 extra(`observability-langfuse`) 설치됨. 없으면 꺼짐 + 경고(클래스명만).
5. §3.6-9의 환경변수 검사 통과.
6. `request_id`가 유효한 trace id 형식(§3.5)일 때만 그 요청을 추적.

잘못된 설정·SDK 초기화 실패·키 누락은 **서비스 기동을 막지 않는다**(로그에는 예외 클래스명만. URL·키 값은 쓰지 않는다). 꺼진 상태에서는 `langfuse`와 `opentelemetry`를 import하지 않는다 — 저장소 현재 코드는 두 패키지가 설치된 환경에서도 import 0개임을 실측했다(P-12a). 키 누락·`tracing_enabled=False`·잘못된 URL은 SDK가 예외 없이 NoOp/무해하게 처리함을 실측했다(P-12 b·c·d). 설정 게이트(3)와 "extra 없음+플래그 켬"은 저장소 구현이 필요해 검증 전이다(P-12 e·g, BLOCKED).

### 3.8.2 요청 경로 격리

- 모든 계측 호출은 하나의 가드(`_safe`)를 거친다. SDK가 던진 **모든 예외를 삼키고**(속도 제한된 경고, 클래스명만) 업무 코드의 반환값·예외·제어 흐름을 바꾸지 않는다.
- **인-프로세스 차단기** [제안, PoC에서 구현했으나 발동 시험은 하지 않았다 — 미검증]: 60초 안에 계측 예외 5회 이상이면 이 프로세스에서 추적을 끈다. 수치는 L-6.
- 요청 경로에서 **`flush()`를 호출하지 않는다**(동기, F12).
- 내보내기는 OTel 배치 처리기가 daemon 스레드에서 한다. 큐는 유한(2048)하고 가득 차면 폐기한다. 장애 모드 8종(연결 거부·응답 없음·500·401·429·5초 지연·TLS 불일치·DNS 실패) 모두 요청 실패 0·응답 동일·메모리 유계(+10~15 MB, 큐 한도)임을 실측했다(P-09). exporter의 재시도(F11)는 export 워커 안에서만 일어나 요청 경로를 막지 않는다. export 실패·폐기로는 추적을 끄지 않는다. 폐기 로그는 우리 경고로 속도 제한해 낸다.
- 알려진 비용: 오버헤드는 export 스레드가 아니라 **요청 경로의 span 생성/갱신**에서 나온다(F19). 그래서 §3.1의 flat 구조를 택했다.

### 3.8.3 종료

- 정상 종료(SIGTERM → uvicorn lifespan 종료): **lifespan 종료 콜백에서 flush/shutdown을 별도 daemon 스레드로 실행하고 `join(timeout=5s)`만 기다린다.** 이 콜백은 **필수**다 — uvicorn은 신호로 종료되어 `atexit`가 실행되지 않으므로(F20) 콜백이 없으면 정상 수신기에서도 span이 전부 유실된다. 5초는 SDK `timeout` 기본값과 같은 상한이며(F12) 이 값을 올리지 않는다. `TimeoutStopSec=120s`에 충분한 여유다.
- 락 상실 종료(`os._exit`, `wiring._terminate_process`): flush하지 않는다. 진행 중 trace의 유실은 **허용**한다(ADR-017).
- `SIGKILL`/OOM: 유실 허용.
- `atexit` 훅을 해제(비공개 속성)하는 방법은 이득이 없어(P-11) 쓰지 않는다.

### 3.8.4 끄는 방법 (롤백 비용 주의)

| 수단 | 효과 | 비용 |
|---|---|---|
| `DASK_LANGFUSE_ENABLED=false`(또는 키 제거) 후 재시작 | 완전 비활성, SDK 미로드 | **재시작하면 in-process 대화가 모두 사라진다**(운영 저장소가 메모리인 동안) |
| `LANGFUSE_TRACING_ENABLED=false` | SDK NoOp (재시작 필요) | 같음 |
| 인-프로세스 차단기 | 계측 예외 폭주 시 자동 | 켜려면 재시작 |
| **런타임 소프트 스위치** [제안, L-6] | 파일 존재를 최대 10초 간격으로 확인해 재시작 없이 끔 | 코드·파일 권한 추가 |

## 3.9 지표 정의 (이름, 단위, 시작/종료, 백분위)

공통: 시계는 `time.perf_counter_ns()`(단조). 모든 지속 시간은 D-ask가 직접 재서 `duration_ms`류(float, ms, 소수 3자리 — 기존 로그와 같은 단위·반올림)로 **루트 속성**에 넣는다. 루트 `duration_ms`는 `RequestCorrelationMiddleware`의 기존 `started` 값을 **재사용**해 로그와 같은 구간을 갖는다.

| 지표 이름 | 기록 위치(속성 키) | 시작 | 종료 | 비고 |
|---|---|---|---|---|
| `dask.chat.e2e_ms` | 루트 `duration_ms` | 미들웨어 `started` 직후(`middleware.py:43`) | `call_next` 반환(`:59-67`) | 서버 시간 |
| `dask.contextualize_ms` | 루트 `contextualize_ms` | `contextualize` 진입 | 반환 | 이력 없으면 LLM 없음(`llm_called=false`) |
| `dask.retrieval_ms` | 루트 `retrieval_ms` | `RetrievalService.retrieve` 진입(`retrieval/service.py:172`) | 반환 | `scripts/retrieval_latency.py`의 C 경계와 동일 |
| `dask.sufficiency_ms` | 루트 `sufficiency_ms` | `EvidenceSufficiencyPolicy.decide` 진입 | 반환 | |
| `dask.generation_ms` | 루트 `generation_ms` | `GenerationService.generate` 진입(`generation/service.py:51`) | 반환 | `INSUFFICIENT`면 `llm_called=false` — **분포에서 분리** |
| `dask.llm_call_ms` | 루트 `llm_call_ms` (+ generation 관측치 지속시간) | `llm.generate` 호출 직전 | 반환/예외 | 비스트리밍 전체 완료 시간. TTFT 아님 |
| `dask.pre_generation_ms` | 루트 `pre_generation_ms` | E2E 시작 | 생성용 `llm.generate` 호출 직전 | TTFT의 하한(참고) |
| `dask.structured_ms` | 루트 `structured_ms` | `StructuredAnswerPort.answer` 진입(`chat.py:260`) | 반환 | Retrieval/Generation 없음 |
| `dask.chat.requests` / `dask.chat.errors` | 루트 `outcome`, `component`, `error_type` 집계 | — | — | 건수 |
| `dask.llm.input_tokens`, `dask.llm.output_tokens` | generation `usage_details` | — | — | Provider 제공값만 (L-5 승인 시) |

**집계 모집단** (백분위는 같은 모집단 안에서만 계산한다):

| 모집단 | 포함 | 제외 |
|---|---|---|
| `RAG` | `outcome ∈ {GROUNDED_ANSWER, INSUFFICIENT_EVIDENCE}`. `llm_called`로 다시 나눈다 | 아래 전부 |
| `STRUCTURED` | `STRUCTURED_ANSWER`, `STRUCTURED_UNSUPPORTED` | |
| 실패 | `SYSTEM_FAILURE`, `CANCELLED` — 건수와 지연을 **따로** | 성공 분포에 섞지 않는다 |
| 집계 제외 | `REPLAYED`, `REQUEST_ERROR` | 건수만 |

outcome 분류: `SystemFailure` → `SYSTEM_FAILURE`; 도메인 요청 오류(`RequestError`, `ConversationNotFound`, `ConversationAccessDenied`, `TurnInProgress`, `TurnIdConflict`) → `REQUEST_ERROR`; 비-`Exception`(`CancelledError` 등) → `CANCELLED`; 그 밖의 `Exception` → `SYSTEM_FAILURE` (P-07로 두 경우 구분 확인).

**백분위**: p50, p95(그리고 꼬리 확인용 p99). nearest-rank — 오름차순 표본에서 1-기반 순위 `ceil(p/100·n)`의 값. 절사·보간·winsorize 없음(`scripts/retrieval_latency.py`와 동일). 표본 수 `n`을 함께 보고하고 **`n < 20`이면 p95를 보고하지 않는다**. 창마다 원시 표본에서 다시 계산하고 백분위를 창 간에 평균내지 않는다.

**산출 경로**: 정본은 루트의 원시 `duration_ms`류 표본이다. Langfuse가 p50을 직접 제공하는지는 미확인(F16, Cloud 필요)이므로 API로 표본을 내려받아 우리 스크립트로 계산하고 기존 로그 `request completed.duration_ms`와 `request_id`로 조인해 교차 검증한다.

## 3.10 의존성

선택 extra `observability-langfuse = ["langfuse>=5.0.4,<6"]`(기본 설치에 포함하지 않음). 전이 의존성으로 `opentelemetry-{api,sdk,exporter-otlp-proto-http,proto,common,…}`(≥1.45,<2), `protobuf`, `requests`, `wrapt`, `backoff` 등이 새로 생긴다(`uv.lock` 갱신 필요). 메서드 이름은 고정한 버전에서 PoC가 확인한 것만 쓴다. API 표면 시험(P-15: 56개 이름)을 회귀 시험으로 영구화한다.

## 3.11 Sentry와의 상호작용 (L-4, 선행 조건)

`init_sentry`의 `sentry_sdk.init`에 `trace_propagation_targets=[]`를 더한다. 효과는 추적 헤더 송출 차단뿐이며 오류 이벤트 내용은 바뀌지 않는다(P-02: `test_observability.py` 35개 무회귀). ADR-018 소유자 승인이 필요하다.

## 3.12 오버헤드 예산 — 수치 미확정, 결정 절차만

r1이 제안한 수치는 철회한다. 근거: (a) 하네스가 같은 호스트·`powersave` 거버너·재부팅 직후 상태라 절대값이 흔들렸고, (b) 포화 closed-loop는 용량 비교이지 사용자 지연의 예측치가 아니며, (c) 예산 후보 기준(절대 ms, 상대 %, 백분위, 처리량)이 서로 다른 것을 지키는데 어느 것을 쓸지 정해지지 않았다. 후보와 결정 절차는 [재검증 계획](../proposals/m10-3-5-perf-revalidation-plan.md) §5·§6이 소유한다. **수치는 재검증 실측 뒤 L-6에서 확정한다.** 참고로 M10-3의 관측값(동시성 1 closed-loop, ABBA 반복)은 추적 off p50 10.94 ms 대비 전체 span 설계 +4.4 ms, flat +1.6 ms였다 — 임계값이 아니라 사실이다.

---

# 4. 기존 canonical 문서와의 충돌 점검

| 문서 | 내용 | 판정 |
|---|---|---|
| System-Architecture §42 | `Observability Stack`은 의도적 미확정 | 범위가 겹친다. ADR-018 선례(Accepted 후 범위 한정 주석)를 따른다. **Draft 동안 §42를 수정하지 않았다.** 소유자 승인(L-2). |
| NFR-P02 / NFR-O03 | 단계별 latency, Retrieval/Sufficiency/Generation/전체, 토큰(측정 가능 시), 실패 요청 수 | 이 ADR이 구현 경로다. 단계별 시간은 **루트 속성**으로 NFR-P02의 "구분하여 확인"을 충족한다(span 트리가 아니라 속성으로). 토큰은 L-5 승인 시. |
| NFR-O01 | 단계별 로그/Trace를 요청 단위로 연결 | `request_id`=trace id(§3.5). |
| NFR-S05, NFR-S04 | 로그에 secret 금지, secret은 환경에 | 키는 환경, 본문·식별자·예외 메시지 미전송. |
| NFR-S02 | Conversation ownership | `owner_id`/`conversation_id` 비전송. |
| NFR-R01 | 컴포넌트 실패가 프로세스를 내리지 않음 | §3.8. |
| ADR-018 | 오류만 보낸다 | 충돌 없음: 별도 채널. 단 §3.11 한 줄 변경(L-4)은 필수. |
| ADR-016/017 | 메모리/PG 저장소, 락 상실 시 `os._exit` | §3.8.3, §3.8.4 반영. |
| AGENTS.md §2 | modular monolith | 프로세스 경계 불변. `dask.ai`/`dask.application`은 수정하지 않는다. |
| 모듈 경계 시험 | inner 모듈은 기술 의존 없음 | `langfuse`/`opentelemetry`는 `dask.tracing` 한 모듈에서만 import(시험 추가). |

판정: **차단하는 충돌은 없다.** 후속 조치: §42 주석(L-2), ADR-018 한 줄(L-4).

---

# 5. 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| **단계별 SDK span(r1의 설계)** | 실측 p50 +4.4 ms(+40%), p99 +23 ms, 포화 시 처리량 약 1/3. 마스크·내보내기·샘플링으로 줄지 않음(F19). flat 구조가 같은 지표를 p50 +1.6 ms로 제공 |
| `sample_rate`로 비용 절감 | CPU 비용이 동일(F19). 표본 손실만 생김 |
| Langfuse 자동 계측(`@observe`, `langfuse.openai`) | 입출력을 기본 캡처(F3) |
| `mask_otel_spans`만으로 예외 메시지 마스킹 | 이벤트·상태 설명은 마스킹 대상이 아님(F6). 구조 규칙이 필요 |
| 이벤트 제거용 커스텀 `SpanExporter` | 구조 규칙으로 이벤트 0이 실측됨. 기본 exporter(압축·헤더) 우회 부작용. 회귀 시험으로 대체(§3.6-7) |
| 전역 TracerProvider를 SDK에 맡김 | 전역 등록(F1) |
| 명시 컨텍스트 전달(`parent_span_id`) | 자식이 납작해지고(P-10) 비용 이득 없음 |
| `trace_id = sha256(request_id)[:16]` | 불필요. `request_id`가 곧 유효한 trace id |
| `session_id=conversation_id`, `user_id=owner_id` | D4 위반 |
| 요청 경로에서 `flush()` | 동기(F12) |
| `atexit`에 종료 flush 의존 | uvicorn SIGTERM에서 실행되지 않음(F20) |
| 환경변수 "경고" 수준 | 실측 위험 6종(P-08). 거부로 상향 |
| Langfuse self-host | 서빙 호스트와 자원 경쟁, Compose는 HA·백업 없음, Docker 권한 미보유. D2가 Cloud 우선 |
| 스트리밍을 먼저 도입해 TTFT 측정 | D1이 범위 밖 |
| 로그만 사용(`duration_ms`) | 교차검증 기준으로 유지. 단계별 분해·장기 비교에는 부족 |

---

# 6. 검증 기록

## 6.1 M10-3 오프라인 PoC (2026-10-22)

격리 venv(`langfuse==5.0.4`, OTel 1.45.1, `openai==2.54.0`), 모든 시험을 loopback만 있는 네트워크 네임스페이스에서 실행, 외부 전송 0, 저장소 불변. 66건 증거 모두 기록. 항목별 결과·수치는 [m10-3-langfuse-poc-results.md](../proposals/m10-3-langfuse-poc-results.md). 요약: P-01~P-12(일부 BLOCKED)·P-14~P-16 통과, P-13 오버헤드는 전체 span 설계가 예산 후보를 크게 초과하고 flat 설계는 근접.

## 6.2 하지 않은 것 (그리고 이유)

- Langfuse Cloud 전송 일체(C-시리즈) — 외부 전송 금지.
- Langfuse의 p50/p95 직접 산출, 과금 단위, 보존·삭제 수단.
- 운영 호스트(`python -m uvicorn --factory`, systemd)에서의 SIGTERM 종료코드.
- 12~20초를 넘는 장시간 메모리 평탄성.
- 전체 span 설계의 p99 꼬리(≈+20 ms)와 HTTP 경로 증폭(직접 호출 대비 약 6배)의 원인 격리.
- 인-프로세스 차단기의 발동 시험.
- `Langfuse()`가 만드는 스레드 3개의 용도.
- 고정된 `openai` 버전에서의 `Response.usage`.
- 동시성 8·32의 open-loop 측정, 현실적 LLM 지연 부하, 반복(ABBA)·CI를 갖춘 비교 — 재검증 계획에서 다룬다.

---

# 7. 남은 위험과 재평가 조건

- **예외 경로 유출**(F5/F6): 구조 규칙이 깨지면 예외 메시지(질문·응답 본문이 섞일 수 있음)가 전송된다. 방어: 규칙 + 영구 회귀 시험 + **변조 시험**(규칙을 일부러 어겨 시험이 실패하는지 확인, §9.3 S-3).
- **환경 의존 누출**(F8, P-08): 배포 환경에 `OTEL_*`/`*_PROXY`가 생기면 활성화가 거부된다. 거부 로직이 빠지면 resource·헤더·목적지가 바뀐다.
- **Sentry 헤더**(§2.4): L-4 없이 켜지 않는다.
- **p99 꼬리와 증폭 원인 미확인**: flat 구조에서는 관측되지 않았으나 원인을 모른다. 새 코드 경로(예: 후속 질문의 맥락화 generation 추가)가 꼬리를 되살릴 수 있다 → 재검증에서 후보별로 확인.
- **GIL/CPU 경쟁**: 포화에서 처리량이 줄어든다(전체 span 약 1/3, flat 약 1/1.5, closed-loop 기준). 실제 서비스는 LLM 대기로 CPU가 한가해 영향이 작을 수 있으나 미측정.
- **큐 폐기로 인한 표본 손실**: 장애/과부하 때 span이 사라져 백분위가 편향된다. 폐기 건수를 우리 경고로 보고.
- **SDK 5.x 내부 변경**: 버전 상한 + API 표면 시험(P-15).
- **Cloud 한도**: Hobby는 월 50k units, 보존 30일, 일반 API 30 req/min. 과금 단위 정의 미확인. flat 구조는 요청당 관측치가 2~3개라 r1 추정(6~10개)보다 유리하나 **재측정 필요**.
- **한국 리전 없음**: US/EU/Japan. 지역 승인 필요.
- **서비스 재시작 비용**: 메모리 저장소인 동안 롤백 = 대화 손실(L-6의 소프트 스위치가 줄인다).
- **측정 오염**: 계측 자체의 오버헤드가 측정하려는 p95를 바꾼다 → on/off A/B가 M10-7의 필수 항목.

---

# 8. 승인 항목

상태 (2026-10-22): **모두 Open.** 이 ADR은 Draft다. (같은 날 Deferred로 보류됨, §11. 아래 항목은 재개 시까지 판단하지 않으며 해소된 것으로 보지 않는다.)

- **L-1** 외부 전송(Langfuse Cloud) 승인: 데이터 지역, 보존 기간, 계정·프로젝트 소유자, 개발/운영 분리, 키 발급·보관. 승인 전에는 실제 사용자 데이터가 흐르는 환경에서 켜지 않는다. C-시리즈는 합성 질문·비운영 환경만.
- **L-2** ADR Draft→Proposed→Accepted 전환과 System-Architecture §42 범위 한정 주석.
- **L-3** 의존성 추가(`langfuse`, 전이 `opentelemetry-*`, `requests` 등) 및 `uv.lock` 변경.
- **L-4** ADR-018 구현 변경: `trace_propagation_targets=[]`. **Langfuse 활성화의 선행 조건.**
- **L-5** 토큰 수집을 위한 `openai_responses.py` 변경(§3.7).
- **L-6** 정책 수치 확정: (a) 오버헤드 예산 — 재검증 계획의 후보 중 기준과 수치 선택, (b) 인-프로세스 차단기 임계값, (c) 런타임 소프트 스위치 도입 여부, (d) 종료 flush 대기 시간(현재 5초 = SDK 기본 상한), (e) 맥락화 generation 포함 여부.
- **L-7** 운영(production) 활성화: 별도 승인.
- **L-8** 범위 확인: M10 작업이 AGENTS.md의 현재 작업 범위(Phase 2 / M1 순서) 밖임을 사용자가 승인. 하위 단계(M10-2~7) 정의와 번호 확정.
- **L-9 (신규)** flat 계측 구조 채택 승인: 단계별 SDK span 대신 루트 속성(§3.1), Langfuse UI 단계 트리를 포기.
- **L-10 (신규)** 호스트 측정 조건 승인: 재검증을 위해 CPU 거버너를 `performance`로 바꾸거나 코어를 고정하는 것은 **서버 설정 변경**이므로 사용자 승인이 필요하다(재검증 계획 §3.1). 승인하지 않으면 거버너 상태를 기록한 채 측정하고 결과에 한계를 명시한다.

---

# 9. 구현 계획 요약 (승인 후; 지금은 실행하지 않음)

## 9.1 단계 [제안]

| 단계 | 내용 | 주요 변경 |
|---|---|---|
| M10-2 | ADR 초안 + PoC 계획 | 문서만 (완료) |
| M10-3 | 오프라인 PoC | 저장소 밖 (완료, 결과 문서) |
| **M10-3.5** | ADR 개정 r2 + 재검증 계획 | 문서만 (이 문서) |
| M10-3.6 | 재검증 실행(승인된 조건에서) → L-6(a) 예산 확정 | 저장소 밖 |
| M10-4a | 계측 코어(기본 꺼짐): 설정, 초기화, 가드, 허용 목록 마스크, 종료 콜백, Sentry 한 줄(L-4) | `tracing.py`(신규), `config.py`, `app.py`, `observability.py`, `pyproject.toml`/`uv.lock`(L-3) |
| M10-4b | 루트 span + 단계 타이머 + outcome 분류 | `middleware.py`, `wiring.py`, `tracing.py` |
| M10-4c | LLM generation + 토큰(L-5) | `wiring.py`, `openai_responses.py` |
| M10-7 | 백분위 산출, on/off A/B, 운영 문서, Cloud 검증(L-1 후) | `scripts/`, `deploy/` |

## 9.2 수정 예상 파일과 최소 변경 범위

| 파일 | 변경 | 단계 |
|---|---|---|
| `src/dask/tracing.py` (신규) | `langfuse`/`opentelemetry`를 import하는 **유일한** 모듈: 초기화(자체 provider·명시 `Resource`), 환경변수 검사, 허용 목록 마스크, 이름 필터, 예외-안전 관측치 래퍼, 가드, 단계 타이머, 종료 flush | 4a~4c |
| `src/dask/composition_root/config.py` | `langfuse_enabled`(기본 `False`), 필요 시 `langfuse_sample_rate` 없음(F19), `load_settings` 매핑, 환경 게이트. 키는 제외 | 4a |
| `src/dask/api/app.py` | 두 팩토리에서 초기화, lifespan 종료 콜백(제한 flush, 필수) | 4a |
| `src/dask/observability.py` | `trace_propagation_targets=[]` | 4a (L-4) |
| `src/dask/api/middleware.py` | 루트 span 1곳(`started` 공유) | 4b |
| `src/dask/composition_root/wiring.py` | `AIPipeline`/`ChatUseCase`/`StructuredAnswerPort`에 넣는 **사본에만** 타이머·outcome 래퍼. `stack.*` 필드는 실제 객체 유지 | 4b~4c |
| `src/dask/infrastructure/llm/openai_responses.py` | `usage` 방어적 읽기 → ContextVar | 4c (L-5) |
| `pyproject.toml`, `uv.lock` | 선택 extra | 4a (L-3) |
| `deploy/dask.env.example`, `deploy/README.md` | 변수, 켜기/끄기/롤백, 환경 위생 | 4a, M10-7 |
| `tests_app/test_tracing_*.py` (신규), `test_module_boundaries.py` | 아래 게이트 시험 | 4a~4c |

**수정하지 않는 것**: `dask.ai`, `dask.application`, `dask.conversation`, `dask.knowledge`, API 응답 스키마, Phase 1 동결 경로(P0/C0/Kanana/S0)와 평가 스크립트, `stack.*` 필드.

## 9.3 게이트 요약

상세 게이트(통과 기준·증거·담당 단계)는 [재검증 계획](../proposals/m10-3-5-perf-revalidation-plan.md) §7이 소유한다. 요약:

- **보안 게이트 S-1~S-9**: import 경계, 전송 내용 canary 전수 검사(속성·이벤트·상태·resource·헤더·로그), **변조 시험**(허용 목록·예외 규칙·명시 Resource·마스크 `None` 금지·환경 검사를 일부러 깨면 시험이 실패), 환경변수 거부, Sentry 헤더 부재, 꺼짐 상태 동일성, API 표면, production 게이트, 로그 위생.
- **성능 게이트 G-1~G-6**: 기준선 잡음 측정, 승인된 예산 충족(동시성 1/8/32 · closed/open-loop), 장애 격리 무악화, 종료 상한, 장시간 메모리 평탄성, 꼬리(p99) 확인.

## 9.4 롤백 절차

1. 즉시: `/etc/dask/dask.env`에서 `DASK_LANGFUSE_ENABLED=false`(또는 키 제거). [소프트 스위치가 승인·구현되어 있으면 먼저 그것을 사용.]
2. 서비스 재시작 — **메모리 저장소이면 대화가 사라짐**을 알리고 시점을 정한다. 재시작 후 시작 로그에서 추적이 꺼졌음을 확인.
3. 외부 송신이 멈췄는지 확인(아웃바운드 연결 없음).
4. Langfuse 프로젝트의 API 키를 폐기하고 환경 파일에서 제거.
5. 코드 롤백이 필요하면 `/opt/dask/previous`로 되돌린다(선택 extra가 없는 release에서 플래그가 켜져 있으면 꺼짐 + 경고로 시작해야 한다 — 시험으로 고정).
6. 수집된 데이터: Cloud 프로젝트에서 삭제/보존 기간 확인(L-1 결정에 따름). 삭제 수단은 미확인(C-10).
7. 이 ADR을 Superseded/Rejected로 표시하고 이유를 기록.

---

# 10. 재평가 조건

- 스트리밍이 도입되면 TTFT 정의를 개정한다(경로별 정의, `completion_start_time`, 구조화 경로의 TTFB).
- 본문(프롬프트/응답) 관측이 필요해지면 이 ADR의 비전송 원칙을 바꾸는 것이므로 새 ADR과 self-host 재검토.
- Langfuse SDK 6.x 또는 서버 대규모 변경 시 PoC를 재실행.
- 운영 저장소가 PostgreSQL로 바뀌면(ADR-016 A-6) §3.8.4의 롤백 비용이 달라진다.
- 재검증(M10-3.6)에서 flat 구조도 예산 후보를 충족하지 못하면 §3.1을 다시 열고 "루트 span 1개(후보 C2)" 또는 샘플링 기반 진단 모드를 검토한다.

---

# 11. Deferred 결정 (2026-10-22)

## 11.1 결정

사용자가 Langfuse 도입을 **보류(Deferred)** 하기로 결정했다. 이 ADR의 §1~§10 본문, PoC 계획·결과 문서, 재검증 계획은 **그대로 보존**한다. 이 절은 보류의 근거와 재개 조건만 추가한다. 상태를 Rejected로 바꾸지 않는다: 아래 재개 조건이 충족되면 같은 문서를 기준으로 재개한다.

- 저장소의 코드·의존성(`pyproject.toml`/`uv.lock`)·Sentry 설정은 이 결정으로 바뀌지 않는다. Langfuse SDK는 설치하지 않는다.
- 이번 목표(`POST /api/v1/chat`의 E2E 지연과 p50/p95 데이터)는 **표준 라이브러리 기반 경량 계측**이 대신 맡는다: [ADR-020](ADR-020-lightweight-latency-instrumentation.md)(Proposed), 설계는 [m10-lightweight-latency-instrumentation-design.md](../proposals/m10-lightweight-latency-instrumentation-design.md).
- §8의 L-1~L-10은 Open인 채로 둔다(보류이지 해소가 아니다). 특히 L-1(외부 SaaS 전송)과 L-4(ADR-018 설정 변경)는 승인되지 않았고, 이 결정은 그 승인을 전제하지 않는다.

## 11.2 근거

증거는 [PoC 결과](../proposals/m10-3-langfuse-poc-results.md)와 이 문서의 §1.1, §6에 있다. 아래 수치는 PoC(저장소 밖, 가짜 provider, 동시성 1 closed-loop, ABBA 순서)의 실측이며 운영 환경 값이 아니다.

| # | 사유 | 근거 |
|---|---|---|
| 1 | **성능 오버헤드**: 요청 경로의 SDK span 생성/갱신 비용이 크고, 마스크·내보내기·샘플링으로 줄지 않는다 | 전체 span 설계 p50 +4.4 ms(+40%)·p99 +23 ms, **flat 설계도 p50 +1.6 ms**. 포화 시 처리량 약 1/3(전체)·약 1/1.5(flat). `sample_rate=0`도 CPU 동일 |
| 2 | **운영 복잡성: 신규 의존성** | `langfuse` + `opentelemetry-*`(≥1.45) + `protobuf` + `requests` 등이 `uv.lock`에 새로 들어온다(현재 lock에 OTel 없음). 상주 스레드 4개 |
| 3 | **정보 유출 통제가 많이 필요** | `@observe` 입출력 기본 캡처, 예외 메시지·스택의 이벤트 전송(마스크로 못 막음), 위험 환경변수 6종, 프록시 환경변수가 내보내기 경로를 바꿈 — 모두 실측 재현. 통제 5종이 필수 |
| 4 | **기존 구성과의 상호작용** | Sentry 기본 통합이 `http.client` 요청에 `sentry-trace`/`baggage`를 붙여 Langfuse로 전송 → ADR-018 설정 변경(L-4) 필요 |
| 5 | **종료·장애 동작이 SDK에 의존** | uvicorn SIGTERM에서 `atexit` 미실행 → 명시 flush 콜백 필수. exporter 재시도·큐 폐기·5초 종료 지연. 서비스 재시작이 곧 대화 손실(메모리 저장소)이라 롤백 비용이 큼 |
| 6 | **승인 항목이 많고 외부 전송 포함** | L-1(외부 SaaS 전송, 한국 리전 없음)을 포함해 L-1~L-10이 모두 Open |
| 7 | **핵심 이점이 이번 목표에 불필요** | 이번 목표(E2E/Retrieval/Generation, p50/p95, 부하 시험 데이터)는 단계 트리 UI·토큰 비용 추적 없이 로그 한 줄로 충족된다 |
| 8 | **미검증 항목이 Cloud 승인 뒤에만 닫힘** | Langfuse에서 p50/p95 직접 산출, 과금 단위, 보존·삭제는 외부 전송 없이는 확인 불가 |

## 11.3 재개 조건

다음 중 하나가 생기면 이 ADR을 Draft로 되돌려 재개할 수 있다. 재개 시 [재검증 계획](../proposals/m10-3-5-perf-revalidation-plan.md)을 그대로 쓴다.

- 단계 트리가 필요한 진단 요구가 생긴다(경량 계측의 단계 필드로 부족할 때).
- 토큰 비용 추적 요구가 생긴다(§3.7).
- 다중 서비스(Phase 3 이후)에서 분산 추적이 필요해진다.
- §8의 승인 항목이 해소된다(특히 L-1, L-4).

## 11.4 경량 계측으로 가져오는 것

PoC에서 얻은 것 중 SDK에 의존하지 않는 것은 ADR-020이 사용한다: 가변 상자 `ContextVar`가 `BaseHTTPMiddleware`와 스레드풀 sync 핸들러를 건너 요청마다 정확히 공유됨(100 동시 요청 실측), `SystemFailure`와 도메인 요청 오류를 구분하는 outcome 분류, nearest-rank 백분위 규약, canary 기반 개인정보 시험 방식.
