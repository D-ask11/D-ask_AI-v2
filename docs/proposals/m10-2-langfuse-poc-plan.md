# M10-2 — Langfuse PoC 계획 (오프라인 우선, Cloud 검증은 승인 후)

- 상태: 계획 문서(2026-10-21). 이 문서를 쓰는 동안 SDK 설치, 실제 Cloud 전송, 서비스 설정 변경, commit/push를 하지 않았다.
- 소유: [ADR-019](../adr/ADR-019-latency-observability-langfuse.md)(Draft)가 결정을 소유하고, 이 문서는 그 결정의 **미검증 가정을 닫는 방법**만 소유한다. 충돌하면 ADR-019를 따른다.
- 입력: M10-1 분석 보고서(저장소 밖), D1~D5(ADR-019 §2.1).
- 표기: **[검증-소스]** 공식 소스를 읽음 · **[검증-실측]** 이 호스트에서 실행 · **[검증-저장소]** 저장소를 읽음 · **[미검증]** · **[승인필요]**.

---

# 1. M10-1 보고서 재확인 결과

M10-1이 인용한 코드 위치 19곳(`middleware.py:35/42/43`, `app.py:274/293`, `chat.py:208/260/277/286`, `pipeline.py:139/161/163/178`, `generation/service.py:78`, `contextualization.py:224`, `openai_responses.py:196`, `wiring.py:717/758/932`)을 `grep -n`으로 다시 확인했고 **모두 일치했다.** HEAD(`a21459e`)와 `origin/main`(`c21d5bb`)의 트리는 같고 작업 트리는 깨끗하다. 아래는 재확인하면서 **고쳐야 한다고 판단한 항목**이다.

| # | M10-1의 서술 | 재확인 결과 | 영향 |
|---|---|---|---|
| R1 | `InFlightMiddleware`를 미들웨어 0번(항상 가장 바깥)으로 표기 | `GatedFastAPI.build_middleware_stack`이 `serving_gate`가 있을 때만 감싼다 → **PostgreSQL 저장소일 때만** 존재. 현재 운영(메모리 저장소)에는 없음 [검증-저장소: `api/serving.py:107-109`] | E2E 종료 시점 비교 항목(M10-1 §11-11)은 PG 구성에서만 의미가 있다 |
| R2 | 래퍼를 `wiring.py:752-766`에서 씌우면 된다 | 맞다. 단 시험이 `stack.retrieval`/`stack.generation`/`stack.pipeline`의 **실제 클래스**를 단정하고(`test_wiring.py:178-179`, `test_semester_mismatch_screen.py:488`) 평가 스크립트가 그 객체를 직접 쓴다 → 래퍼는 **`AIPipeline`/`ChatUseCase`에 넣는 사본에만** 둬야 하고 `stack.*` 필드를 바꾸면 안 된다 [검증-저장소] | M10-4/5 설계 제약 추가 |
| R3 | trace id = `create_trace_id(seed=request_id)` | `request_id`(`uuid4().hex`)가 이미 유효한 32자 hex trace id다. **그 자체를 쓰는 것이 더 단순하고 D4에 맞다** [검증-저장소 + 검증-소스] | ADR-019 §3.5 |
| R4 | OTel 전역 provider 등록 여부 [미확인] | **확인**: provider를 넘기지 않고 전역이 없으면 Langfuse가 만들어 전역 등록한다. `tracer_provider`를 넘기면 전역 설정 없음 [검증-소스] | 자체 provider 사용(ADR-019 §3.6-3) |
| R5 | `mask_otel_spans`를 예외 메시지 유출의 두 번째 벽으로 기대 | **불충분**: 마스크는 속성만 본다. 예외는 OTel 기본값으로 span 이벤트(`exception.message`, `exception.stacktrace`)와 상태 설명(`"Type: message"`)에 기록되며 마스크는 이벤트·상태를 건드리지 않는다 [검증-소스] | 예외를 SDK에 통과시키지 않는 구조 규칙이 1차 방어(ADR-019 §3.6-5) |
| R6 | `update(level=, status_message=)` 지원 여부 [미확인] | **확인**: 지원한다. `usage_details`/`model`/`completion_start_time`은 generation 타입에서만 쓰이고 span 타입에서는 조용히 무시된다 [검증-소스] | 토큰은 generation observation에만 |
| R7 | `flush()` 동작 [미확인] | **확인**: 동기, timeout 무시(TODO), Langfuse API에 timeout 인자 없음. 요청 경로 호출 금지, 종료 시 별도 스레드 + 제한 join [검증-소스] | ADR-019 §3.8 |
| R8 | (없음) | **새 발견**: Sentry(기본 `StdlibIntegration`)가 `http.client` 요청에 `sentry-trace`/`baggage`(trace id, environment, git release)를 붙인다. 현재 `init_sentry` 설정으로 loopback에서 **실측**했고 `trace_propagation_targets=[]`로 사라짐을 실측 [검증-실측] | ADR-019 §2.4, §3.11, L-4 |
| R9 | 서비스 재시작을 롤백 수단으로 암시 | 운영 저장소가 메모리인 동안 재시작은 대화 손실이다 [검증-저장소: `deploy/README.md`] | 롤백 비용 명시, 소프트 스위치 제안(L-6) |
| R10 | `propagate_attributes` 사용 가능성 | `as_baggage=True`는 나가는 HTTP 헤더로 값을 싣는다 [검증-소스] | 사용 금지 |

M10-1의 나머지 코드 서술(호출 흐름, 경로 분기, 지표 경계, 구조화 경로의 캐시 읽기 전용, 클라이언트 연결 종료 미처리, 단일 `llm` 공유)은 변경 없이 유지한다.

---

# 2. PoC 구분

| 구분 | 이름 | 네트워크 | 설치 | 필요한 허가 |
|---|---|---|---|---|
| **P-시리즈** | 오프라인 PoC | loopback만. 외부 송신 0 (§3 가드) | 격리 venv에 `langfuse==5.0.4` 설치 필요 | **설치 허가**(ADR-019 L-3의 PoC 한정판). 이 문서 작성 단계에서는 실행하지 않음 |
| **C-시리즈** | Cloud 검증 | Langfuse Cloud로 송신 | 위와 동일 | **L-1 승인**(지역·계정·키) + 합성 트래픽만 |
| **S-시리즈** | 저장소 변경 없는 확인 | 없음 | 없음 | 이미 수행(ADR-019 §6.1) |

P-시리즈로 닫을 수 있는 것은 P에서 닫고, **서버 쪽 동작**(수신·표시·백분위·과금 단위·보존)만 C에서 닫는다.

---

# 3. PoC 안전 규칙

1. **저장소 `.venv`와 `/opt/dask`를 건드리지 않는다.** 격리 venv를 scratchpad 아래 새 디렉터리에 만든다(`uv venv` 후 `uv pip install "langfuse==5.0.4"`). 저장소 `pyproject.toml`/`uv.lock`은 수정하지 않는다. 설치 결과(`pip freeze`)를 증거 파일로 남긴다. 저장소 코드는 `PYTHONPATH=src`로 읽기 전용 import한다.
2. **송신 가드 3중.** (a) `LANGFUSE_BASE_URL=http://127.0.0.1:<port>` 고정, (b) `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` 제거와 `NO_PROXY=127.0.0.1`, (c) 프로세스 안에서 `socket.socket.connect`를 감싸 **loopback이 아닌 주소로의 연결 시도를 예외로 만들고 시도 자체를 기록**하는 가드를 가장 먼저 로드(`sitecustomize` 대신 시험 harness 최상단). 가능하면 (d) `unshare -rn`(네트워크 네임스페이스, loopback만)으로 실행. 가드가 한 번이라도 발동하면 그 PoC 항목은 **실패**로 처리한다.
3. **가짜 키만 쓴다**: `pk-lf-poc`, `sk-lf-poc` 형식의 비밀 아닌 값. 실제 키는 이 단계에서 만들지도 쓰지도 않는다.
4. **합성 데이터만**: 질문·답변·근거 자리에는 고유 canary 문자열(예: `CANARY-QUERY-…`, `CANARY-OWNER-…`)을 쓴다. 실제 사용자 질문·대화·문서 본문을 쓰지 않는다. LLM과 임베딩은 fake로 대체한다.
5. **`DASK_ENVIRONMENT=test`**, 운영 DB(5432/5433/5434)에 접속하지 않는다. `dask.service`에 영향 없음(별도 프로세스, 다른 포트).
6. 모든 결과는 증거 파일(JSON/텍스트)로 저장하고 실행 명령·SDK 버전·OTel 버전·시각을 함께 기록한다. "통과"는 증거 파일이 있을 때만 쓴다.

**Sink**: 표준 라이브러리 `http.server` 기반 loopback 수신기(여러 모드). 수신 본문(gzip+protobuf)은 `opentelemetry-proto`로 디코드해 span 속성·이벤트·상태·resource·헤더를 JSON으로 저장한다.

---

# 4. P-시리즈 (오프라인)

각 항목: 목적 → 방법 → **합격 기준** → 닫는 가정. 등급 표기는 이 문서 작성 시점 기준.

### P-01 Provider 소유권과 resource
- 목적: 자체 `TracerProvider`를 넘기면 전역이 건드려지지 않고, 넘기지 않으면 전역이 등록됨을 확인(F1). 자체 provider일 때 `environment`가 어떻게 붙는지 확인.
- 방법: ① 전역 `ProxyTracerProvider` 상태에서 `Langfuse(tracer_provider=own)` 후 `trace.get_tracer_provider()` 확인. ② provider 없이 생성해 전역 등록 확인(대조군). ③ 내보낸 resource 속성 키 목록 저장.
- 합격: ①에서 전역 변화 없음, ②에서 등록됨(소스 확인과 일치), resource 키가 허용 집합(`langfuse.environment`, `langfuse.release`, 있다면 `telemetry.sdk.*`, `service.name`)뿐.
- 닫는 가정: ADR-019 §3.6-3, 환경 속성 부착 방식.

### P-02 Sentry 공존
- 목적: 이 저장소의 `init_sentry` 설정과 Langfuse가 한 프로세스에서 서로 영향을 주지 않는다.
- 방법: `init_sentry`(no-op transport) 후 Langfuse 초기화. ① 기존 `tests_app/test_observability.py` 전체 실행(저장소 코드 그대로, 격리 venv에서 `PYTHONPATH=src`). ② `SystemFailure` 한 건을 일으켜 Sentry 봉투 전체에서 Langfuse 관련 문자열·trace id 부재 확인. ③ Langfuse가 내보낸 span에서 `sentry` 문자열·Sentry trace id 부재 확인. ④ 전역 provider가 Sentry 소유가 아님을 확인.
- 합격: 기존 시험 무회귀, 교차 오염 0건.
- 닫는 가정: F2(소스 읽기)를 실행으로 확인.

### P-03 Sentry → 외부 요청 헤더
- 목적: Langfuse exporter(`requests`→`urllib3`→`http.client`)에 Sentry 헤더가 붙는지, `trace_propagation_targets=[]`가 막는지 확인.
- 방법: loopback sink가 받은 요청 헤더를 비교: (a) 현재 `init_sentry`, (b) `trace_propagation_targets=[]` 추가.
- 합격: (a)에서 `sentry-trace`/`baggage` 관찰 여부를 사실대로 기록, (b)에서 두 헤더 모두 없음.
- 사전 결과: 같은 현상을 `http.client`로 직접 실측했다(ADR-019 §2.4, 부록 A). 이 항목은 `requests` 경로를 닫는다.
- 닫는 가정: ADR-019 §3.11, L-4.

### P-04 자동 입출력 캡처
- 목적: `@observe`의 기본 캡처(대조군)와 컨텍스트 매니저 사용 시 캡처 없음을 확인.
- 방법: canary 질문을 인자로 받는 함수에 ① `@observe`(기본), ② `@observe` + `LANGFUSE_OBSERVE_DECORATOR_IO_CAPTURE_ENABLED=false`, ③ `start_as_current_observation` + 허용 키 `.update()`만. sink에서 `langfuse.observation.input/output` 속성과 canary 검색.
- 합격: ①에서 canary 검출(대조군 성립), ②·③에서 0건.
- 닫는 가정: F3, F4.

### P-05 예외 경로 (가장 중요)
- 목적: 예외가 SDK 컨텍스트 매니저를 통과할 때의 누출을 확인하고, 구조 규칙으로 막히는지 확인.
- 방법: canary가 든 메시지의 예외를 ① 컨텍스트 매니저에 **통과**시켜(대조군) sink에서 `exception` 이벤트·`exception.message`·`exception.stacktrace`·상태 설명 확인, ② ADR-019 §3.6-5 패턴(본문에서 잡아 `error_type`만 기록, 정상 종료 후 재던짐), ③ `BaseException`(`asyncio.CancelledError`, `KeyboardInterrupt`) 경로, ④ `mask_otel_spans` allowlist를 켠 상태에서 ①을 다시 실행해 마스크가 이벤트를 못 막음을 확인(F6).
- 합격: ①에서 누출 검출(대조군), ②·③에서 이벤트 0개, 상태 설명에 클래스명만, 재던져진 예외가 원래 객체/원래 메시지로 호출자에게 도달(`raise captured` 후 traceback 보존), ④에서 F6 확인.
- 닫는 가정: F5, F6, ADR-019 §3.6-5/7. **이 결과로 §3.6-7의 (a) 이벤트 제거 exporter 필요 여부를 결정한다.**

### P-06 `mask_otel_spans` 동작
- 목적: allowlist 마스크가 속성을 지우는 정확한 방법과 실패 모드를 확인.
- 방법: ① 허용 키만 남기는 마스크(`delete_attributes`), ② `None` 반환(F7 fail-open) — 의도적으로 해서 모두 통과함을 확인, ③ 예외 발생 → 배치 전체 폐기와 로그 문구(`error='%s'`에 우리 예외 메시지가 들어간다는 점 포함), ④ 잘못된 patch → 해당 span만 폐기, ⑤ 마스크가 보는 `resource_attributes`와 바꿀 수 없음 확인, ⑥ 마스크 실행 스레드(export worker vs 호출 스레드).
- 합격: ①로 허용 외 속성 0, ②③④가 문서/소스 동작과 일치, 우리 마스크는 어떤 입력에서도 `None`을 반환하지 않음(속성 기반 fuzz 포함), 마스크 예외 로그에 canary 없음.
- 닫는 가정: F6~F8, ADR-019 §3.6-6.

### P-07 Exporter 전송 내용 전수 검사
- 목적: 실제 HTTP 본문과 헤더에 금지 데이터가 없음을 확인.
- 방법: harness로 `/chat` 한 건을 흉내(fake LLM·fake retrieval, canary가 질문·prompt·answer·chunk·owner·키·`conversation_id`·예외 메시지·`OTEL_RESOURCE_ATTRIBUTES`·`OTEL_SERVICE_NAME`에 존재). sink가 받은 모든 요청의 헤더와 디코드한 span 전체(속성·이벤트·링크·상태·resource·scope)를 직렬화해 canary 검색. 헤더의 `Authorization`은 가짜 키의 Basic 값임을 확인하고 로그·디스크에 남지 않음 확인.
- 합격: canary 0건. 허용 키 집합과 정확히 일치(허용 외 키 0).
- 닫는 가정: ADR-019 §3.4 전체.

### P-08 환경변수 위생
- 목적: 흩어진 환경변수가 목적지·resource·큐에 미치는 영향 확인.
- 방법: `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME`, `OTEL_BSP_*`, `HTTPS_PROXY`를 하나씩 설정하고 sink에서 목적지·resource·배치 크기 관찰. 자체 `Resource`를 직접 생성한 경우와 `Resource.create`의 차이.
- 합격: 어떤 설정에서도 데이터가 sink(Langfuse base_url) 밖으로 가지 않거나, 가는 경우를 목록화해 preflight 경고/명시 코드로 막는 방법이 정해짐. `OTEL_RESOURCE_ATTRIBUTES` 값이 export되면 resource 생성 방식을 바꿔 차단.
- 닫는 가정: ADR-019 §3.6-3/9.

### P-09 실패 격리
- 목적: Langfuse 쪽 장애가 `/chat`의 성공 여부·본문·지연에 영향을 주지 않음을 확인.
- 방법: 실제 `create_app` 경로(fake LLM, 인메모리 저장소)를 `TestClient`와 별도로 uvicorn 프로세스 + 부하 도구(표준 라이브러리 스레드 또는 `httpx`)로 구동. sink 모드: ① 포트 닫힘(connection refused), ② accept 후 무응답(hang), ③ HTTP 500, ④ 401, ⑤ 429 + `Retry-After`, ⑥ 응답 5초 지연, ⑦ DNS 실패(존재하지 않는 호스트명 — 송신 가드 예외로 대체해 실제 질의 없이), ⑧ TLS 실패(자체 서명). 각 모드에서 N=500 요청, 동시성 1/8/32. 추적 꺼짐 대비 A/B.
- 합격(기준값은 **제안**, L-6 승인 필요): ① 모든 모드에서 `/chat` 실패율 0·본문 동일, ② 추적 꺼짐 대비 p95 증가 ≤ max(5 ms, 5%), ③ 프로세스 RSS 증가가 유계(큐 2048×span 크기 이내, 10분 부하 후 plateau), ④ 로그에 키/Authorization/canary 없음, ⑤ 큐 폐기 경고가 속도 제한되어 로그 폭주 없음.
- 닫는 가정: F11, ADR-019 §3.8.2. 부수: OTLP exporter의 기본 timeout·재시도(§6.2의 미확인).

### P-10 컨텍스트 전파
- 목적: sync `def` 핸들러(스레드풀)와 `BaseHTTPMiddleware`에서 루트-자식 관계와 trace id가 정확한지 확인.
- 방법: 미들웨어에서 루트를 만들고 `trace_context={"trace_id": request_id, "parent_span_id": …}`를 **명시적으로** 넘기는 방식과 자동 전파에 맡기는 방식을 비교. 동시 50 요청의 span을 sink에서 모아 trace별로 부모-자식·trace id=`request_id` 일치·교차 오염 0 확인.
- 합격: 명시 전달 방식에서 100% 정확. 자동 전파가 어긋나면 명시 방식 채택(그 사실을 기록).
- 닫는 가정: M10-1 §3.2의 전파 가정, F15(유효하지 않은 id의 `ValueError` 경로가 호출되지 않음을 가드 시험으로 확인).

### P-11 종료
- 목적: 종료가 서비스 정지를 지연시키지 않음을 확인.
- 방법: sink 무응답(hang) 상태에서 SIGTERM → lifespan 종료 콜백(별도 스레드 + `join(5s)`) 소요 시간, Langfuse `atexit` 훅의 추가 지연, `os._exit` 경로에서 flush 없음과 유실 확인. 큐에 데이터가 있을 때/없을 때.
- 합격: 프로세스 종료가 `TimeoutStopSec=120s`보다 충분히 짧다(기준: 최대 ~10초, 제안). `atexit`가 무한 대기를 만들면 설계 변경.
- 닫는 가정: F12, ADR-019 §3.8.3.

### P-12 비활성 경로
- 목적: 꺼진 상태의 안전.
- 방법: ① 플래그 꺼짐: `sys.modules`에 `langfuse`/`opentelemetry` 없음, 응답·헤더·`stack.pipeline` 구성 바이트 동일. ② 키 없음/잘못된 URL/extra 미설치: 서비스 기동, 경고에 클래스명만. ③ `LANGFUSE_TRACING_ENABLED=false`: NoOp, 요청 영향 없음. ④ `production`에서 플래그 켬: 꺼짐 + 경고.
- 합격: 모두 기동 성공, 데이터 송신 0, 로그에 키·URL 값 없음.
- 닫는 가정: F13, ADR-019 §3.8.1.

### P-13 오버헤드 (GIL 포함)
- 목적: 계측이 측정 대상을 바꾸는 정도를 정량화.
- 방법: fake LLM/retrieval(고정 지연 주입)로 `/chat`을 켜짐/꺼짐 교차(ABBA) 실행. 동시성 1/8/32, 각 N≥2000. 지표는 요청 지연의 p50/p95 차이와, 계측 래퍼 자체 시간(`perf_counter_ns`로 래퍼 진입/퇴장 측정). export worker의 CPU 점유 측정. 마스크 켬/끔 분리.
- 합격(기준값 제안): 계측이 더하는 지연 p50 ≤ 1 ms, p95 ≤ 3 ms(동시성 1), 동시성 32에서 p95 증가 ≤ 5%. 넘으면 span 수 축소·샘플링을 설계에 반영.
- 닫는 가정: ADR-019 §3.8.2 GIL 위험, M10-7 오버헤드 예산(L-6).

### P-14 초기화 시 네트워크
- 목적: `Langfuse()`/`get_client()` 생성이 네트워크를 호출하지 않는지, 서버 불가 시 기동을 막지 않는지 확인.
- 방법: 송신 가드에서 연결 시도 기록. 생성 직후·유휴 상태·첫 span 후를 구분. `auth_check()`는 호출하지 않는다.
- 합격: 생성 시점 연결 시도 0(있으면 기동 경로에서 분리).
- 닫는 가정: F13의 미검증 부분.

### P-15 API 표면 (회귀 시험으로 영구화)
- 목적: 우리가 쓰는 SDK 메서드·인자가 고정 버전에 존재함을 확인.
- 방법: `Langfuse(...)` 생성자 인자(`tracer_provider`, `mask_otel_spans`, `should_export_span`, `sample_rate`, `flush_at`, `flush_interval`, `timeout`, `tracing_enabled`, `environment`), `start_as_current_observation(as_type="span"|"generation", name=, trace_context=)`, `.update(...)`, `create_trace_id`, `flush`, `shutdown`에 대해 `inspect.signature`로 확인하는 시험. 문서에서 이름이 확인되지 않은 것은 쓰지 않는다.
- 합격: 모두 존재. 이 시험을 `tests_app/`에 넣는다(M10-3).
- 닫는 가정: ADR-019 §3.10.

### P-16 토큰 사용량
- 목적: D3 구현의 방어적 읽기 검증.
- 방법: 고정 `openai` 버전(`>=2.9,<3` 중 설치된 것)의 `Response.usage` 타입을 격리 venv에서 확인(`usage`가 `None`일 수 있는지 포함). fake client로 usage 있음/없음/형식 이상 3경우를 어댑터에 넣어 ContextVar 값과 generation `usage_details` 확인. 캐시 토큰은 기록하지 않음.
- 합격: 없음/이상 형식에서도 `generate` 결과·예외가 달라지지 않음. `usage_details`에 정수 `input`/`output`만.
- 닫는 가정: F17, ADR-019 §3.7, L-5.

---

# 5. C-시리즈 (승인된 Cloud 환경에서만)

**전제**: ADR-019 L-1 승인(지역·계정·키), L-3 승인, 비운영 환경(`DASK_ENVIRONMENT=development`), 개발 전용 프로젝트, **합성 질문만**(고정 목록, 실제 사용자 데이터 없음), 키는 `/etc/dask/dask.env` 같은 환경 파일에만. P-02, P-03, P-05, P-07, P-09의 합격 증거가 먼저 있어야 한다. 각 C 항목은 Langfuse 화면과 API 응답을 증거로 남긴다(스크린샷 또는 JSON).

| ID | 확인할 것 | 합격 |
|---|---|---|
| C-01 | 수신: 합성 `/chat` N건이 Cloud에 도달, trace id = `request_id`로 검색 가능 | 로그의 `request_id`로 trace를 찾음, 누락률 기록 |
| C-02 | 화면에 입력/출력 필드가 비어 있고 canary·본문·식별자가 어디에도 없음(UI, trace 상세, metadata, 이벤트, resource) | 0건 |
| C-03 | **p50/p95 산출**: 대시보드와 Metrics API(`langfuse.api.metrics.metrics(query=…)`, v2)에서 latency의 p50, p95 집계가 존재하는지, 측정 이름(measure/aggregation)이 무엇인지 | 존재하면 우리 원시 `duration_ms`로 계산한 nearest-rank 값과 비교해 차이를 기록. 없으면 API로 표본을 내려받는 경로(M10-7 스크립트)를 확정 |
| C-04 | Cloud의 observation 지속 시간과 우리 `duration_ms`의 차이 | 차이의 크기와 방향을 기록(정본은 `duration_ms`) |
| C-05 | **과금 단위**: 요청 1건당 소모되는 units(관측치 수 vs units 대응), Hobby 한도(50k/월)에 대한 환산, 부하 시험에서의 소진 속도 | 단위 정의를 확정해 ADR §7의 "추정"을 대체 |
| C-06 | 수신 지연: 요청 후 화면에 보이기까지 시간 | 기록 |
| C-07 | 속도 제한(429)·일시 장애 시 SDK 동작과 요청 영향 (P-09 ⑤의 실서버 판) | 요청 영향 0 |
| C-08 | `environment`/`release` 표기와 필터, 개발/운영 프로젝트 분리 | 의도한 값만 표시 |
| C-09 | SDK 5.0.4 ↔ Cloud 서버 호환(경고/거부 없음), `x-langfuse-ingestion-version` 처리 | 오류 없음 |
| C-10 | 보존(30일 Hobby)·삭제 수단: 프로젝트/trace 삭제가 가능한지(API/UI) | 롤백 6단계(데이터 삭제) 가능 여부 확정 |
| C-11 | Sentry 헤더 부재의 실서버 확인(Cloud가 받은 요청 헤더는 볼 수 없으므로 P-03으로 갈음). 대신 Sentry 쪽 이벤트 수·내용 무변화 확인 | 무변화 |

C-시리즈는 L-7(운영 활성화)과 별개다. C가 통과해도 운영 활성화는 별도 승인이다.

---

# 6. 지표 산출 절차 (M10-7에서 구현, 여기서는 정의만)

ADR-019 §3.9가 이름·시작/종료·모집단·백분위 방법을 소유한다. 절차:

1. 입력: (a) Langfuse에서 내려받은 observation의 `duration_ms` 속성과 `outcome`/`route_kind`/`retrieval_mode`/`llm_called`, (b) 같은 기간 journald의 `request completed` 로그(`request_id`, `duration_ms`, `http_status`).
2. 교차 검증: `request_id`로 조인해 루트 `duration_ms`가 로그와 일치(같은 `started` 사용) — 불일치 비율과 최대 차이를 보고.
3. 모집단 분리(ADR §3.9 표). 재생·요청 오류는 건수만.
4. 각 (환경, `route_kind`, `retrieval_mode`, `llm_called`) 별로 nearest-rank p50/p95와 `n`. `n < 20`이면 p95 생략.
5. 출력: 표 + 원시 표본 파일 해시. 창 간 백분위 평균 금지.
6. Retrieval은 `scripts/retrieval_latency.py` 경계 C와 같은 정의라서, 같은 코퍼스·질문에서 벤치마크 값과 운영 계측 값을 비교할 수 있다(비교는 환경·부하 차이를 명시).

측정 단위는 밀리초(ms), 소수 3자리. 지표 이름은 `dask.chat.e2e_ms`, `dask.retrieval_ms`, `dask.generation_ms`, `dask.llm_call_ms`, `dask.contextualize_ms`, `dask.sufficiency_ms`, `dask.pre_generation_ms`, `dask.structured_ms`, `dask.chat.requests`, `dask.chat.errors`, `dask.llm.input_tokens`, `dask.llm.output_tokens`. **TTFT 관련 이름은 정의하지 않는다.**

---

# 7. 실행 순서와 게이트

```text
[이번 단계] ADR-019 Draft + 이 계획          ← 문서만
   │  사용자 검토
   ▼
G1  PoC 설치 허가(격리 venv, langfuse==5.0.4)           → P-01 … P-16
   │  P-05, P-07, P-09, P-12가 합격해야 다음으로
   ▼
G2  ADR-019 Proposed/Accepted 결정(L-2), L-3, L-4, L-5, L-6 결정
   ▼
M10-3 … M10-6 구현 (기본 꺼짐, 별도 브랜치, 단계마다 PR)
   ▼
G3  L-1 외부 전송 승인(지역·계정·키)                    → C-01 … C-11 (합성 트래픽, 비운영)
   ▼
M10-7 측정·문서·롤백 리허설
   ▼
G4  L-7 운영 활성화 승인(별도)
```

게이트 어디서든 합격 기준을 못 채우면 그 항목의 설계(ADR-019의 해당 절)를 고치거나 기능을 접는다. 합격 기준을 낮추지 않는다.

---

# 8. 이 단계의 결과 분류

## 검증된 사실
- 저장소 코드 경로와 줄 번호(19곳 재확인), 스트리밍 부재, 단일 `llm` 공유, 시험이 `stack.*` 실제 클래스를 단정, `InFlightMiddleware`는 `serving_gate`가 있을 때만, 연결 종료 미처리, 운영 메모리 저장소(재시작=대화 손실).
- ADR-019가 안 쓰이는 번호이고 ADR-015는 예약 번호.
- Sentry 2.72.0(설치본): 기본 통합에 OTel 없음, 전역 provider를 건드리는 통합은 둘뿐이며 D-ask는 쓰지 않음. **현재 설정에서 `http.client` 요청에 `sentry-trace`/`baggage`가 붙음(실측), `trace_propagation_targets=[]`가 막음(실측).**
- Langfuse 5.0.4/OTel 1.45.0 소스 읽기: F1, F3~F15(ADR-019 §2.3). 특히 provider 전역 등록 조건, `@observe` 기본 캡처, 예외가 이벤트·상태 설명으로 기록됨, `mask_otel_spans`가 속성만 다루고 `None`이면 fail-open·예외면 배치 폐기, `flush` 동기·timeout 무시, 큐 2048·오래된 것부터 폐기·비차단 `on_end`.
- OpenAI `ResponseUsage` 필드 이름(`main` 소스).

## 미검증 가정 (PoC로 닫을 것)
- Langfuse 5.0.4 소스가 배포물과 동일한지, 읽지 못한 부분(`LangfuseResourceManager` 전체, `client.py` 100,000자 이후, OTLP exporter 재시도/timeout/실패 로그).
- 자체 provider 사용 시 `environment` 부착, `Resource` 생성 방식과 `OTEL_RESOURCE_ATTRIBUTES`의 영향.
- `Langfuse()` 생성 시 네트워크 호출 여부, 서버 불가 시 실제 지연·메모리, GIL 영향, 종료(`atexit`) 지연.
- Sentry 헤더가 Langfuse의 `requests` 경로에도 붙는지(추론; `http.client`로는 실측).
- 스레드풀·`BaseHTTPMiddleware`에서의 컨텍스트 전파.
- 예외가 다른 경로로 이벤트를 만드는지(P-05가 `BaseException` 포함해 확인).
- Metrics API의 p50 집계·latency measure 이름, 과금 단위 정의, Cloud의 삭제 수단.
- 고정 `openai` 버전의 `Response.usage` 가능한 값(`None` 여부).

## 사용자 승인 필요 항목 (ADR-019 §8)
L-1 외부 전송(지역·보존·계정·키) · L-2 ADR Accepted와 System-Architecture §42 주석 · L-3 의존성 추가 · L-4 ADR-018 구현 한 줄(`trace_propagation_targets=[]`) · L-5 `openai_responses.py` 변경(토큰) · L-6 예산·정책 수치와 소프트 스위치 · L-7 운영 활성화 · L-8 범위 확인과 M10-2~7 정의. 그 밖에 **PoC 실행 자체의 설치 허가(G1)**.

---

# 부록 A. Sentry 헤더 실측 스크립트 (이 단계에서 실행한 것)

loopback 전용, no-op Sentry transport, 설치된 `sentry-sdk 2.72.0`. 저장소 `.venv`로 실행했고 설치·네트워크 송신 없음.

```python
import http.client, http.server, threading, json
import sentry_sdk
from sentry_sdk.transport import Transport
from dask.composition_root import Settings
from dask.observability import init_sentry, tag_request_id
from dask.log import bind_request_id

seen = {}
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        seen.update({k.lower(): v for k, v in self.headers.items()})
        self.send_response(200); self.end_headers()
    def log_message(self, *a): pass
srv = http.server.HTTPServer(("127.0.0.1", 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()

class Null(Transport):
    def capture_envelope(self, envelope): pass

# variant B only: inject trace_propagation_targets=[]
# _orig = sentry_sdk.init; sentry_sdk.init = lambda **kw: _orig(trace_propagation_targets=[], **kw)

init_sentry(Settings(sentry_dsn="https://publickey@o0.ingest.sentry.invalid/1",
                     environment="development"), transport=Null())
bind_request_id("a" * 32); tag_request_id("a" * 32)
c = http.client.HTTPConnection("127.0.0.1", srv.server_port)
c.request("POST", "/probe", body=b"{}", headers={"Content-Type": "application/json"})
c.getresponse().read()
print(json.dumps({k: v for k, v in seen.items() if k in ("sentry-trace", "baggage")}, indent=1))
```

결과 A(현재 설정): `sentry-trace: <trace>-<span>`, `baggage: sentry-trace_id=<trace>,sentry-environment=development,sentry-release=<git sha>`. 결과 B(`trace_propagation_targets=[]`): 헤더 없음(`{}`).
(`environment="production"`은 `Settings`가 `admin_bearer_secret`을 요구해 `development`로 실행했다.)
