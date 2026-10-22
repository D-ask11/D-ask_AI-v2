# M10-3 — Langfuse 오프라인 PoC 결과

- 실행일: 2026-10-22 (재부팅 후 전 항목 재실행). 기준 저장소: `origin/main` = `c21d5bb` (HEAD와 트리 동일).
- 계획: [m10-2-langfuse-poc-plan.md](m10-2-langfuse-poc-plan.md) P-01~P-16. 결정: [ADR-019](../adr/ADR-019-latency-observability-langfuse.md)(Draft).
- 범위: 오프라인 PoC만. **외부 Langfuse Cloud로 전송하지 않았다.** 운영 서비스·DB를 건드리지 않았다. 저장소의 기존 코드·`pyproject.toml`·`uv.lock`을 바꾸지 않았고 commit/push도 하지 않았다(`git status`: 이 문서와 이전 단계 문서 2개만 untracked).
- 표기: **PASS** = 계획서의 합격 기준을 충족(대조군은 "누출이 재현됨"이 합격). **FAIL** = 기준 미달. **BLOCKED** = 이 단계에서 수행할 수 없음. **[실측]** 이 호스트에서 실행해 확인, **[소스]** 소스를 읽어 확인, **[미검증]**.

---

## 0. 판정 (먼저 읽을 것)

**M10-4(실제 SDK 연동): 조건부 GO — 단, ADR-019 초안 그대로는 NO-GO.**

| 항목 | 판정 | 요약 |
|---|---|---|
| 정보 노출 통제 (자동 캡처, 예외, mask, exporter, 환경변수) | **GO** | 통제 수단이 모두 실측으로 검증됨. 통제 없이는 누출이 재현됨(대조군). 통제 수단 5가지가 **필수 조건**이다(§6). |
| 장애 격리 | **GO** | 8개 장애 모드 전부 요청 실패 0건, 응답 동일, 메모리 유계, 로그에 키 없음. |
| 종료 동작 | **GO (조건 있음)** | 최악 약 5.9초. 단 SIGTERM 경로는 `atexit`가 실행되지 않아 **lifespan 종료 콜백의 명시적 flush가 필수**. |
| 성능 예산 (ADR-019 §3.8·§3.9의 span 구성) | **NO-GO** | 요청당 SDK span 8개 설계는 p50 +4.4 ms(+40%), p99 +23 ms, 포화 시 처리량 1/3. 제안 예산(p50 ≤ 1 ms, p95 ≤ 3 ms)을 크게 초과. |
| 성능 대안 ("flat" 설계) | **GO (예산 재확정 필요)** | 루트 span 1개 + LLM generation 1개, 단계 시간은 루트 속성으로 기록: p50 +1.6 ms, p95 +1.9 ms, p99 +2 ms. 필요한 지표를 모두 내보냄을 검증. 예산의 p50 항목(1 ms)은 0.6 ms 초과. |
| Cloud 전용 항목 (C-시리즈) | **BLOCKED** | 외부 전송 금지 조건. p50/p95 대시보드 산출, 과금 단위, 수신 확인은 승인 후에만 가능. |

**GO의 조건 (M10-4 착수 전 ADR-019를 고쳐야 하는 것):**
1. 요청당 SDK 관측치는 **루트 span + LLM generation만**(flat 설계). 단계별 SDK span은 만들지 않는다(§4.3).
2. Sentry `trace_propagation_targets=[]` 적용(L-4) — Sentry 헤더가 Langfuse 요청에 실제로 실린다(§3, P-03).
3. 종료: 정상 종료(SIGTERM) 경로에서 **lifespan 콜백이 제한 시간(≤5초) flush**.
4. 활성화 전 환경변수 검사(`OTEL_*`, `*_PROXY`가 있으면 추적 끔) + **명시적 `Resource`** 사용.
5. 예외는 SDK 컨텍스트 매니저를 통과시키지 않는 구조 + 허용 목록 마스크(절대 `None` 반환 금지).
6. 정정: ADR-019 §2.3의 F11(재시도 없음)·F12(`shutdown` 최대 30초)는 설치된 SDK 동작과 다르다(§7).

절차 게이트는 그대로 남는다: L-1(외부 전송), L-2(ADR 승인), L-3(의존성), L-4(ADR-018 변경), L-5(어댑터 변경), L-6(예산·정책), L-7(운영).

---

## 1. 환경과 방법

| 항목 | 값 |
|---|---|
| 격리 환경 | `/tmp/m10-3-poc/venv` (uv, CPython 3.12.14). 저장소 `.venv`·`/opt/dask`와 분리 |
| 설치 | `langfuse==5.0.4`, `opentelemetry-{api,sdk,exporter-otlp-proto-http,proto}==1.45.1`, `openai==2.54.0`, `requests==2.34.2`, `urllib3==2.8.0`, `protobuf==7.36.2`, 저장소 `.venv`와 같은 버전의 `fastapi 0.115.14`·`starlette 0.46.2`·`sentry-sdk 2.72.0`·`uvicorn 0.34.3`·`pytest 8.4.2` 등(`pip-freeze.txt`) |
| 저장소 코드 | `PYTHONPATH`로 읽기 전용 import. `PYTHONDONTWRITEBYTECODE=1`, pytest `-p no:cacheprovider`. 실행 전후 `git status` 동일 |
| 네트워크 격리 | 모든 테스트를 `unshare -rn`(새 네트워크 네임스페이스, loopback만)에서 실행 + 프로세스 내 송신 가드(`sitecustomize`: 비-loopback `connect`/이름 해석을 기록하고 거부). 가드 기록 `evidence/*.egress.log`. 의도한 예외: P-09 `dns` 모드의 4건(존재하지 않는 호스트 이름 해석 시도, 거부됨) |
| 키 | 가짜 값(`pk-lf-poc`/`sk-lf-poc`). 실제 키 없음 |
| 데이터 | 합성 canary 문자열만 |
| 수신기 | loopback OTLP/HTTP 수신기(모드: ok/hang/500/401/429/slow), 부하 시험에서는 **별도 프로세스**(GIL 오염 방지) |
| 앱 | 저장소의 실제 `create_app`·`build_stack`·`build_chat_use_case`에 결정적 가짜(임베딩·LLM)를 주입, 실제 uvicorn(스레드)로 구동 |
| 계측 코드 | **PoC 전용**(저장소 코드 아님): 자체 `TracerProvider`, 허용 목록 마스크, 이름 허용 목록 필터, 예외-안전 span, 래퍼. ADR-019 설계의 구현체이며 `stack.*` 필드는 바꾸지 않고 `AIPipeline`/`ChatUseCase`에 넣는 사본에만 래퍼를 씌움 |
| 증거 | 66건 JSON(`{id,status,summary,details}`) + 수신기/로그 출력. 원본 `/tmp/m10-3-poc/evidence/`, **복사본 `~/.cache/dask-m10-3-poc/`**(하네스 포함, 재부팅 대비) |

**측정 한계 (먼저 알아 둘 것)**
- 호스트는 오늘 08:12에 재부팅되었고 CPU 거버너가 `powersave`다. 저부하 페이싱(40 req/s) 측정은 코어 클럭이 흔들려 절대값이 어제의 약 2배였다. 그래서 **오버헤드 결론은 동시성 1 closed-loop(코어가 계속 바쁨)의 ABBA 반복**으로만 내렸다(off 세 번이 10.94/10.95/10.94 ms로 거의 동일 → 재현성 확인).
- 이전 세션(재부팅 전)에서 같은 시험을 이미 한 번 실행했고 결과가 이번 재실행과 일치했다(예: 추적 off p50 10.8~10.9 ms, on 14.5~15.4 ms). 그 증거 파일은 재부팅으로 사라졌다. 또 다른 Claude 세션이 같은 작업을 병행했으나 종료되어 교차검증은 얻지 못했다.
- 부하 시험 창은 12~20초다. 메모리 "평탄" 판단은 이 길이에 한정된다.

---

## 2. 결과 요약

| ID | 항목 | 결과 | 핵심 |
|---|---|---|---|
| P-01 | 자체 provider / 전역 | **PASS** | 자체 provider를 넘기면 전역 불변, 안 넘기면 Langfuse가 전역 `TracerProvider` 등록. trace id 보존 |
| P-02 | Sentry 공존 | **PASS** | 교차 오염 0, 저장소 `test_observability.py` 35개 통과(Langfuse 초기화 유무 동일) |
| P-03 | Sentry → 외부 요청 헤더 | **PASS** (발견) | 현재 설정에서 `sentry-trace`/`baggage`가 Langfuse 요청에 실림. `trace_propagation_targets=[]`로 제거 |
| P-04 | 자동 입출력 캡처 | **PASS** | `@observe` 기본은 입출력 캡처(누출 재현). 환경변수/허용 목록 마스크로 차단 |
| P-05 | 예외 기록 | **PASS** | 예외를 SDK에 통과시키면 메시지·스택이 이벤트로 유출(재현), 마스크는 못 막음. 구조 규칙으로 차단 |
| P-06 | `mask_otel_spans` | **PASS** | 7개 하위 검증 통과. `None`=fail-open, 예외=배치 폐기, 실행 스레드 확인 |
| P-07 | 전송 내용 전수 검사 | **PASS** | 6개 시나리오, canary 0건, 허용 외 키 0, 이벤트 0 |
| P-08 | 환경변수 위생 | **PASS** (조건) | 위험 변수 6종 발견. 명시적 `Resource` + 탐지기로 차단 |
| P-09 | 장애 격리 | **PASS** | 10개 모드 요청 실패 0, 응답 동일, 메모리 유계 |
| P-10 | 컨텍스트 전파 | **PASS** | 암묵 전파가 정확히 중첩. 명시 컨텍스트는 자식을 납작하게 만듦 |
| P-11 | 종료 | **PASS** (조건) | 최악 5.9초. SIGTERM은 명시 flush 필수 |
| P-12 | 비활성 경로 | **PASS** (일부 BLOCKED) | a·b·c·d·f 통과. 운영 게이트·extra 미설치+플래그 켬은 BLOCKED |
| P-13 | 오버헤드 | **FAIL** (예산) / flat 설계는 근접 | §4.3 |
| P-14 | 초기화 네트워크 | **PASS** | 초기화·유휴 연결 0건 |
| P-15 | API 표면 | **PASS** | 설계가 쓰는 56개 이름 모두 존재 |
| P-16 | 토큰 사용량 | **PASS** | 유효한 정수일 때만 기록, 이상 형태에서도 업무 결과 불변 |

---

## 3. 항목별 상세

### P-01 자체 TracerProvider — PASS  (`P-01.private`, `P-01.control`)
- 자체 `TracerProvider`를 `tracer_provider=`로 넘기면 전역이 `ProxyTracerProvider` 그대로. 넘기지 않으면 `ProxyTracerProvider → TracerProvider`로 바뀜(대조군). [실측]
- 내보낸 resource 키: `telemetry.sdk.{language,name,version}`, `service.name=unknown_service:python`, `service.instance.id`(프로세스별 무작위 UUID). `langfuse.environment`는 resource가 아니라 **span 속성**으로 붙음. `langfuse.release`는 설정하지 않으면 없음.
- trace id는 `trace_context`로 준 `request_id` 형태 그대로 보존됨.

### P-02 Sentry 공존 — PASS  (`P-02.coexistence`, `p02_plugin.json`)
- `init_sentry`(저장소 코드) + Langfuse(자체 provider): 전역 provider 변화 없음, Sentry 봉투에 Langfuse 문자열 없음·예외 메시지 `[redacted]`·`request_id` 태그 유지, Langfuse 본문에 Sentry 문자열·예외 canary 없음. [실측]
- 저장소 `tests_app/test_observability.py`: Langfuse 없이 35 passed, **Langfuse 초기화 + 백그라운드 span 지속 생성 상태에서도 35 passed**(그 동안 Langfuse는 16 span을 수신기로 내보냄). [실측]

### P-03 Sentry → 외부 요청 헤더 — PASS, **새 발견**  (`P-03.A`, `P-03.B`)
- 실제 Langfuse exporter(OTel 1.45.1은 urllib3→`http.client` 경로를 쓰고 Sentry 기본 통합이 가로챔)의 요청 헤더:
  - 현재 `init_sentry`: `sentry-trace: <trace>-<span>`, `baggage: sentry-trace_id=…,sentry-environment=development` **관찰됨**.
  - `trace_propagation_targets=[]` 추가: 두 헤더 **없음**.
- 이전 단계에서 `http.client`로 직접 확인한 현상을 **실제 exporter 요청으로** 확정했다. 이 변경(L-4) 없이 켜면 Sentry의 environment·trace id(조건에 따라 release)가 Langfuse로 전송된다.

### P-04 자동 입출력 캡처 — PASS  (`P-04.default`, `P-04.envoff`, `P-04.default_mask`)
- `@observe` 기본: `langfuse.observation.input/output` 캡처 → canary가 전송됨(**누출 재현**). 명시 `capture_input=False/capture_output=False`와 컨텍스트 매니저는 캡처하지 않음.
- `LANGFUSE_OBSERVE_DECORATOR_IO_CAPTURE_ENABLED=false`: 기본 `@observe`도 캡처 없음.
- 허용 목록 마스크를 켜면 `@observe`를 기본값으로 둬도 canary가 전송되지 않음(2차 방어 성립).

### P-05 예외 기록 — PASS  (`P-05.raw`, `P-05.raw_masked`, `P-05.structural`)
- **대조군**: 예외를 SDK 컨텍스트 매니저에 통과시키면 span에 `exception` 이벤트(`exception.message`, `exception.stacktrace`) 3개와 상태 설명이 생기고 canary(`VALUE`, `SF`, `CAUSE`, `CHAINED`)가 전송됨(**누출 재현**). `CancelledError`·`KeyboardInterrupt`는 OTel이 `Exception`만 기록하므로 이벤트가 없음.
- **마스크를 켜도 동일하게 누출**: `mask_otel_spans`는 속성만 다룬다.
- **구조 규칙**(본문 안에서 잡아 클래스명만 기록, SDK 컨텍스트 매니저를 정상 종료한 뒤 원래 예외를 그대로 재던짐): 5종 예외 모두 이벤트 0, canary 0, 상태 설명 없음, span `level=ERROR`, 호출자에게 원래 객체·메시지·원 프레임이 보존된 채 도달. `CancelledError`/`KeyboardInterrupt`도 정상 재전파.

### P-06 `mask_otel_spans` — PASS  (`P-06.mask`)
1. 허용 목록 마스크: 허용 외 속성(`input`, `output`, `metadata.secret`, 임의 OTel 속성) 전부 제거, canary 0. [실측]
2. `None` 반환 → **모든 span이 그대로 통과(fail-open)**, canary 전송됨. [실측]
3. 마스크가 예외 → **배치 전체 폐기**, 수신 0건. Langfuse 로그: `Masking error: mask_otel_spans raised an exception. Dropping export batch. span_count=1 error='<예외 메시지>'` — **우리 마스크의 예외 메시지가 로그에 그대로 찍힌다**(마스크가 던지는 예외에 데이터를 넣지 말 것).
4. 잘못된 patch 하나 → 그 span만 폐기(4개 중 2개 전송).
5. 실행 스레드: 타이머 구동 내보내기는 `OtelBatchSpanRecordProcessor` 스레드, 명시 `flush()`는 호출 스레드.
6. `OtelSpanPatch` 필드는 `set_attributes`, `delete_attributes`뿐. 마스크는 resource 속성을 볼 수 있으나 바꿀 수 없음.
7. 무작위 3000건: 허용 목록 마스크가 `None`을 반환하거나 허용 외 키를 남긴 경우 0건.

### P-07 전송 내용 전수 검사 — PASS  (`P-07.payload`)
- 시나리오(실제 uvicorn, 6개 요청): RAG, 후속 질문(맥락화 LLM 호출), 재생(replay), 타 owner 403, 구조화 식단, LLM 실패 500. 코드: `200/200/200/403/200/500`.
- canary(질문 2종, owner 2종, 답변, chunk 본문, 문서 id, 문서 제목, LLM 오류 메시지, `OPENAI_API_KEY`, 관리자 시크릿, 실제 `conversation_id`·`turn_id`)를 **전송 본문 전체에서 검색 → 0건**. 헤더의 `Authorization`은 가짜 키의 Basic 값뿐. 앱 로그에 키 흔적 0.
- 내보낸 span 속성 키는 모두 허용 목록 안, `exception` 이벤트 0, 상태 설명은 클래스명(`SystemFailure`, `ConversationAccessDenied`)뿐.
- 모든 요청에서 `X-Request-ID` == Langfuse trace id.
- **발견**: 예외 분류가 필요하다. 타 owner 403(`ConversationAccessDenied`)은 `REQUEST_ERROR`여야 하고 `SystemFailure`만 `SYSTEM_FAILURE`다. 이 분류 함수(`classify_exception`)를 PoC에 넣어 두 outcome이 각각 맞게 기록됨을 확인.

### P-08 환경변수 위생 — PASS(조건)  (`P-08.*`)
| 변수 | 결과 |
|---|---|
| `OTEL_RESOURCE_ATTRIBUTES` | **위험** — resource 속성(canary)이 전송됨 |
| `OTEL_SERVICE_NAME` | **위험** — `service.name`에 전송됨 |
| `OTEL_EXPORTER_OTLP_TRACES_HEADERS` | **위험** — 임의 헤더가 Langfuse 요청에 추가됨(범용 `…_HEADERS`는 관찰되지 않음) |
| `OTEL_SDK_DISABLED=true` | **위험** — 아무것도 내보내지 않음(조용한 비활성) |
| `OTEL_BSP_MAX_QUEUE_SIZE` 등 | **위험** — 큐 크기 2로 줄이면 6 span 중 2개만 전송 |
| `HTTP_PROXY`/`http_proxy` | **위험** — 내보내기가 프록시(디코이)로 향함, 원래 서버로 0 |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `…_TRACES_ENDPOINT` | 무해 — SDK가 endpoint를 명시하므로 무시됨 |
| 압축 변수들 | 무해 |
- 완화: 직접 `Resource({"service.name": "dask"})` 또는 빈 `Resource({})`를 쓰면 `OTEL_RESOURCE_ATTRIBUTES`·`OTEL_SERVICE_NAME` 누출이 사라진다(`Resource.create`/기본 생성은 환경에서 합쳐 누출). 나머지(헤더, SDK 비활성, 큐, 프록시)는 **환경변수 탐지기**(`OTEL_*`, `HTTP(S)_PROXY`, `ALL_PROXY` 이름만 반환)로 활성화 전에 거부하는 방식이 필요. 탐지기는 위험 변수 10/10 탐지, 정상 환경 오탐 0 (`P-08.detector`).

### P-09 장애 격리 — PASS  (`P-09.*`, 40 req/s, 동시성 8, 20초, 모드당 800 요청)
| 모드 | 실패 | p50 | p95 | p99 | RSS(kB) | 큐 폐기 로그 | exporter 경고/오류 | 수신 span |
|---|---|---|---|---|---|---|---|---|
| off(추적 없음) | 0 | 24.4 | 32.8 | 36.4 | 78.8→79.7 | – | – | – |
| ok(정상 수신기) | 0 | 45.4 | 69.9 | 84.7 | 91.6→92.9 | 0 | 0 | 5632 |
| refuse(연결 거부) | 0 | 43.1 | 62.5 | 74.8 | 91.6→102.3 | 1 | 경고13·오류6 | – |
| hang(응답 없음) | 0 | 43.7 | 61.7 | 68.6 | 91.6→101.5 | 1 | 오류3 | 2048 |
| 500 | 0 | 44.4 | 78.4 | 89.1 | 91.5→92.9 | 0 | 오류11 | 5632 |
| 401 | 0 | 44.8 | 78.5 | 95.9 | 91.6→92.1 | 0 | 오류11 | 5632 |
| 429 + Retry-After | 0 | 45.9 | 64.7 | 80.2 | 91.7→100.4 | 2 | 경고19·오류4 | 11776 |
| slow(5초 지연) | 0 | 43.5 | 73.3 | 82.6 | 91.6→99.5 | 2 | – | 2048 |
| TLS 불일치 | 0 | 39.9 | 62.6 | 69.0 | 91.5→106.7 | 2 | 경고13·오류6 | 0 |
| DNS 실패 | 0 | 46.4 | 68.4 | 86.9 | 91.6→103.3 | 1 | 경고13·오류6 | – |
| off2(후행 기준) | 0 | 22.5 | 29.9 | 33.2 | 78.8→79.5 | – | – | – |
- **합격**: 전 모드 요청 실패 0, 응답 본문(`answer`) 모두 동일, 로그에 키·Authorization 없음, 큐 폐기 경고는 몇 건(속도 제한됨), 메모리 증가는 큐 한도(+10~15 MB)로 유계. 수신기가 죽거나 느려도 요청이 막히지 않음.
- **기준 ②(추적 off 대비 p95 증가 ≤ max(5 ms, 5%))는 이 시험에서 FAIL**: ok가 off보다 p50 +21 ms, p95 +37 ms. 이 항목은 장애가 아니라 **추적 비용**이라 P-13에서 분해했다(그 결과는 §4). 장애 모드 vs 정상 수신기(ok) 비교는 p50 ±6 ms 이내, p95 −8~+9 ms 이내(저부하 페이싱의 잡음 수준이라 통계적으로 구분되지 않음; 앞서 off 두 번도 3 ms 차이).
- 관찰(소스 정정에 쓰임): exporter는 일시 오류를 **재시도**한다(`Transient error … retrying in 1.00s`, 429의 `Retry-After` 준수). hang/slow에서는 첫 요청 하나만 전달되고 큐가 가득 차 나머지는 버려짐(수신 span 2048). 로그 메시지에는 호스트·경로만 있고 본문·키는 없음.
- 한계: 20초 창이라 장시간 평탄성은 미검증. 증가량(+10~15 MB)은 가득 찬 큐의 크기로 보이나 장시간 시험이 필요하다.

### P-10 컨텍스트 전파 — PASS  (`P-10.explicit`, `P-10.implicit`)
- 동시 클라이언트 50개 × 2턴(맥락화 호출 포함) = 100 요청, 각각 trace 1개, 교차 오염 0, 모든 trace id가 응답 `X-Request-ID`와 일치.
- **암묵 전파**(루트만 `trace_context`로 trace id 지정, 자식은 컨텍스트에 맡김): `BaseHTTPMiddleware` + 스레드풀 sync 핸들러에서도 **650개 자식이 모두 올바른 부모 아래 중첩**(예: `llm.generate`는 `ai.generate` 아래).
- **명시 전달**(자식마다 `trace_context`+`parent_span_id`=루트): 구조는 맞지만 **550개 자식이 루트 아래로 납작해짐**(중첩 100개만 유지).
- 결론: 자식은 암묵 전파, 루트만 명시. 어제 M10-1에서 "컨텍스트 전파는 깨지기 쉽다"고 한 우려는 이 스택에서는 해당하지 않음.

### P-11 종료 — PASS(조건)  (`p11_part1.json`, `p11_part2.json`)
| 시나리오 | 종료까지 | 수신 span | 비고 |
|---|---|---|---|
| 정상 종료, 정상 수신기 | 0.9 s | 20 | `atexit`가 종료 시 flush |
| 정상 종료, 응답 없는 수신기 | 5.9 s | 20 | 종료가 약 5초 지연 |
| `client.shutdown()` 직접, 응답 없음 | 5.01 s | 20 | SDK `timeout` 기본 5초가 상한 |
| 제한 스레드(join 5 s) 후 종료 | 5.89 s | 20 | 스레드 5.01 s 후에도 생존, 종료는 지연되지 않음 |
| 제한 스레드 + atexit 해제(비공개 속성) | 5.89 s | 20 | 이득 없음 |
| `os._exit` | 즉시 | **0** | 락 상실 경로: 유실(설계상 허용) |
| uvicorn SIGTERM, 콜백 없음, 정상 수신기 | 0.15 s | **0 (유실)** | 종료코드 −15 |
| uvicorn SIGTERM, lifespan 콜백(제한 flush), 정상 수신기 | 0.18 s | **210 (전부)** | 콜백 0.02 s |
| uvicorn SIGTERM, 콜백 없음, 응답 없는 수신기 | 0.13 s | 0 | |
| uvicorn SIGTERM, lifespan 콜백, 응답 없는 수신기 | 5.15 s | 210 | 콜백 5.01 s 후 포기 |
- 핵심: **uvicorn은 SIGTERM에 신호로 종료(종료코드 −15)하며 `atexit` 훅이 실행되지 않는다.** 콜백이 없으면 정상 수신기에서도 span이 전부 유실된다. → lifespan 종료 콜백에서 flush가 필수. 최악 종료 지연 약 5초(`TimeoutStopSec=120s`에 충분한 여유).
- 한계: 종료코드 −15 자체는 이 하네스의 `uvicorn.run` 동작이다. 운영 `python -m uvicorn --factory` 경로와 systemd의 종료코드 처리는 ADR-017에 이미 기록되어 있어 여기서 다시 측정하지 않았다.

### P-12 비활성 경로 — PASS (일부 BLOCKED)
| 하위 | 결과 | 근거 |
|---|---|---|
| a. 저장소 `create_app` + 채팅 스택 | **PASS** | Langfuse·OTel이 설치된 venv에서도 `langfuse`/`opentelemetry` 모듈 import 0개(`P-12.a_repo_imports`) |
| b. 키 없음 | **PASS** | 생성자 예외 없음, "disabled" 경고, NoOp, 본문 실행, loopback 연결 0 |
| c. 잘못된 URL | **PASS** | 예외 없음, 본문 실행, 로그에 키 없음 |
| d. `LANGFUSE_TRACING_ENABLED=false` | **PASS** | 예외 없음, 연결 0 |
| f. extra 미설치 패턴 | **PASS(패턴만)** | `ImportError`를 잡아 꺼짐 유지 가능. 이를 수행할 저장소 모듈은 아직 없음 |
| e. `production`에서 플래그 켜면 꺼짐 | **BLOCKED** | 설정 게이트가 저장소에 구현되어 있지 않음(M10-3 구현 대상) |
| g. extra 없는 release + 플래그 켬 | **BLOCKED** | 위와 동일 |

### P-13 오버헤드 — FAIL(예산) / flat 설계로 완화 확인  (`P-13.*`)
동시성 1, closed-loop, 12초. (ms)
| 구성 | p50 | p95 | p99 | CPU/요청 | 추적 off 대비 Δp50 |
|---|---|---|---|---|---|
| off A/B/C | 10.94 / 10.95 / 10.94 | 11.7 / 11.6 / 11.7 | 12.3 / 12.0 / 12.3 | 6.2 | – |
| 전체 span 설계 (ok) A/B | 15.39 / 15.38 | 16.9 / 16.9 | **35.0 / 35.7** | 10.8 | **+4.4** |
| ↳ 마스크·필터 없음 | 15.34 | 17.4 | 29.4 | 10.5 | +4.4 (마스크는 원인 아님) |
| ↳ SDK 끔(NoOp tracer, 래퍼만) | 12.10 | 13.1 | 13.6 | 7.3 | +1.2 |
| ↳ `sample_rate=0` | 15.47 | 16.8 | 36.5 | 10.8 | +4.5 (**샘플링은 CPU 절감 수단이 아님**) |
| ↳ 루트 span만 | 11.84 | 12.7 | 13.5 | 7.2 | +0.9 |
| ↳ 파이프라인 span 7개만(루트 없음) | 14.09 | 15.5 | 34.3 | 9.5 | +3.2 |
| ↳ 암묵 컨텍스트 | 14.98 | 16.5 | 33.7 | 10.4 | +4.0 |
| ↳ GC 끔 | 14.73 | 15.7 | 23.2 | 9.9 | +3.8 (p99 일부만 줄어 GC가 주원인 아님) |
| **flat 설계** A/B | **12.56 / 12.60** | **13.5 / 13.6** | **14.0 / 14.4** | 8.0 | **+1.6** |

- 단일 span 비용(단일 스레드, 20000회): 순수 OTel 약 10 µs, Langfuse 관측치 약 62 µs, 메타데이터 포함 래퍼 약 112 µs. HTTP 없이 `ask()`를 직접 호출한 경우 추적 비용은 요청당 약 +0.76 ms(8 span ≈ 95 µs/span). **HTTP/ASGI/스레드풀 경로에서는 같은 span이 +4.4 ms로 약 6배**: 이 차이의 원인은 격리하지 못했다.
- **p99 꼬리**: 전체 span 설계는 p99가 12 ms → 35 ms(약 70 요청마다 한 번 20 ms 안팎 정지). 마스크·내보내기·GC·샘플링 어느 것을 꺼도 사라지지 않았고 flat 설계에서만 사라졌다. 원인은 **[미검증]**.
- 포화 부하(closed-loop, 코어 소진) — 처리 능력 비교:
  | 동시성 | off n / p50 / p95 | 전체 span n / p50 / p95 | flat n / p50 / p95 | CPU/요청 off·전체·flat |
  |---|---|---|---|---|
  | 8 | 4935 / 12.4 / 25.9 | 2633 / 21.0 / 56.0 | 3447 / 16.6 / 38.6 | 2.16 · 4.66 · 3.26 |
  | 32 | 9306 / 24.2 / 46.3 | 2944 / 107.9 / 202.4 | 6425 / 36.1 / 79.5 | 1.35 · 4.21 · 1.93 |
  전체 span 설계는 포화 시 처리량이 약 1/3, flat은 약 1/1.5. 실제 서비스는 LLM 대기(초 단위)로 CPU가 한가하므로 이 수치는 상한 용량 비교이고 사용자 지연의 직접 예측치가 아니다.
- **예산 판정**(ADR-019 §3.8의 *제안* 값: 동시성 1에서 p50 ≤ 1 ms, p95 ≤ 3 ms, 동시성 32에서 p95 증가 ≤ 5%): 전체 span 설계 **FAIL**(p50 +4.4, p95 +5.2). flat 설계는 p95 +1.9로 **충족**, p50 +1.6으로 **0.6 ms 초과**, 동시성 32 포화에서는 +72%로 5% 기준을 충족하지 못함. 예산 값 자체가 승인 전 제안(L-6)이므로, 포화 closed-loop 기준을 그대로 쓸지는 재정의가 필요하다.
- **flat 설계 검증**(`P-13.flat_check`): RAG 루트 속성에 `retrieval_ms`·`generation_ms`·`sufficiency_ms`·`contextualize_ms`·`duration_ms`·`outcome`·`http_status`·`request_id`, 구조화 루트에 `structured_ms`(retrieval/generation 없음), SDK 관측치는 루트와 `dask.llm.generate` generation뿐(3 요청 → 5 span), canary 0, 허용 외 키 0.
- 정직한 한계: 하네스는 클라이언트·서버가 같은 호스트이고 CPU 거버너가 `powersave`다. 절대값은 운영과 다르다. 상대 비교(같은 하네스 내 ABBA)만 신뢰한다.

### P-14 초기화 네트워크 — PASS  (`P-14.init_network`)
- `Langfuse(...)` 생성, `get_client()`, 3초 유휴, 첫 span 생성 직후까지 **loopback 청취 소켓으로의 연결 0건**. 첫 내보내기는 배치 타이머(약 5초) 이후 시작되어 6건(내 수신기가 즉시 닫아 재시도됨).
- 초기화 시 생성된 스레드: `OtelBatchSpanRecordProcessor` 외 3개(`Thread-2~4`, 용도는 확인하지 못함). `auth_check()`는 호출하지 않았다.

### P-15 API 표면 — PASS  (`P-15.api_surface`)
`Langfuse.__init__`의 15개 인자, `start_as_current_observation`의 13개 인자, `observation.update`의 9개 인자, 메서드 7개(`create_trace_id`(정적 호출 가능, 32자 hex), `flush`, `shutdown` 등), 타입 5개, `observe` 인자, `span_filter.is_langfuse_span` — 합계 56개 이름이 5.0.4에 모두 존재. 이 시험을 `tests_app/`의 회귀 시험으로 영구화할 것(M10-3 구현).

### P-16 토큰 사용량 — PASS  (`P-16.usage`)
- `openai 2.54.0`: `Response.usage` 타입은 `Optional[ResponseUsage]` — **`None`일 수 있음** [실측]. `ResponseUsage` 필드: `input_tokens`, `output_tokens`, `total_tokens`(int), `input_tokens_details`, `output_tokens_details`.
- 방어적 읽기(정수·0 이상·bool 제외, 예외 삼킴, 추정 없음): 실제 `ResponseUsage` → `{input:120, output:30, total:150}`. `None`·속성 없음·문자열·음수·bool·일부만·접근 시 예외 7종 → 모두 기록 안 함(`None`). **8개 형태 모두 `generate()`의 반환 텍스트가 동일**, 제공자 실패(incomplete)는 여전히 `SystemFailure`.
- Langfuse: `usage_details`는 **generation 관측치에만** 내보내진다(`{"input":120,"output":30,"total":150}`). span 타입에 넣으면 조용히 무시됨. 캐시/추론 토큰은 전송되지 않음(`cached`/`reasoning`/`cache_write` 문자열 0).
- PoC는 저장소 어댑터를 상속한 대체 클래스로 검증했다. 저장소 `openai_responses.py`는 바꾸지 않았다(L-5).
- 한계: 저장소가 고정한 `openai` 버전(`>=2.9,<3` 중 lock의 값)이 아니라 설치된 2.54.0으로 확인.

---

## 4. 설계 결정 입력

### 4.1 노출 통제 (필수 5종 — 모두 실측 검증)
1. `@observe`·`langfuse.openai` 미사용 + `LANGFUSE_OBSERVE_DECORATOR_IO_CAPTURE_ENABLED=false`(P-04).
2. 예외를 SDK 컨텍스트 매니저에 통과시키지 않는 래퍼(P-05). 마스크로는 막을 수 없다.
3. `mask_otel_spans` 허용 목록, `None` 금지, 예외 메시지에 데이터 금지(P-06).
4. 명시적 `Resource` + 활성화 전 환경변수 탐지(P-08).
5. Sentry `trace_propagation_targets=[]`(P-03).

### 4.2 장애·종료 (P-09, P-11, P-12)
관측은 요청 성공·응답을 바꾸지 못한다. 종료는 lifespan 콜백에서 ≤5초 제한 flush(SDK 기본 `timeout`이 상한이므로 올리지 말 것). 락 상실 `os._exit` 경로의 유실은 허용.

### 4.3 관측치 구조 (P-10, P-13) — ADR-019 개정 제안
| 항목 | ADR-019 초안 | 제안 |
|---|---|---|
| 요청당 SDK 관측치 | 약 8개(단계별 span) | **2개**: 루트 span + LLM generation(토큰용) |
| 단계 지표 | 각 단계 span의 `duration_ms` | 루트 속성 `retrieval_ms`, `generation_ms`, `llm_call_ms`, `contextualize_ms`, `sufficiency_ms`, `structured_ms`, `pre_generation_ms` (D-ask가 `perf_counter_ns`로 측정) |
| 자식 컨텍스트 | 명시 전달 | 암묵 전파(루트만 `trace_context`) |
| 비용 | p50 +4.4 ms, p99 +23 ms | p50 +1.6 ms, p99 +2 ms |
| 잃는 것 | – | Langfuse UI의 단계별 트리(루트 속성으로 대체). 구조화 경로는 영향 없음 |
단계별 SDK span은 필요할 때만 켜는 진단용 옵션(낮은 샘플링)으로 남길 수 있다. `sample_rate`는 CPU 절감 수단이 아니므로(P-13) 이 옵션은 애초에 별도 플래그여야 한다.

---

## 5. 미검증 / BLOCKED

| 항목 | 상태 | 이유 / 다음 |
|---|---|---|
| C-01~C-11 (Cloud 수신, UI 표시, p50/p95 산출, 과금 단위, 보존·삭제) | **BLOCKED** | 외부 전송 금지. L-1 승인 후 |
| p50/p95를 Langfuse에서 직접 얻는 방법 | **미검증** | Cloud 필요. 대비책: `duration_ms`를 내려받아 nearest-rank로 계산(ADR §3.9) |
| 전체 span 설계의 p99 꼬리(≈+20 ms)와 HTTP 경로 증폭(직접 호출 +0.76 ms → HTTP +4.4 ms) 원인 | **미검증** | GC·마스크·내보내기·샘플링 모두 원인 아님. flat 설계에서 사라짐 |
| 장시간(수 분 이상) 메모리 평탄성 | **미검증** | 시험 창 12~20초 |
| 운영 호스트(`python -m uvicorn --factory`, systemd)에서의 SIGTERM·종료코드 | **미검증** | 하네스는 `uvicorn.run` |
| P-12 e, g (설정 게이트, extra 없음+플래그 켬) | **BLOCKED** | 저장소 구현 필요 |
| `Langfuse()`가 만드는 스레드 3개(`Thread-2~4`)의 용도 | **미검증** | |
| 저장소 lock에 고정된 `openai` 버전에서의 `Response.usage` | **미검증** | 설치본 2.54.0만 확인 |
| 동시성 32에서의 예산 기준(포화 closed-loop vs 실제 대기가 있는 부하) | **재정의 필요** | L-6 |
| 네트워크 정책이 있는 실제 운영 환경의 프록시·DNS 구성 | **미검증** | 호스트 상태에 의존 |

## 6. ADR-019 정정 필요 사항 (이번 실측으로 드러난 것)
1. **F11**: "내보내기 예외는 재시도 없이 배치를 버린다" → 설치된 OTel 1.45.1 exporter는 **일시 오류를 재시도한다**(`Transient error … retrying in 1.00s`, 429 `Retry-After` 준수). 최종 실패 후 폐기.
2. **F12**: "`shutdown`은 최대 30초 join" → 실측 **약 5.0초**(Langfuse `timeout` 기본 5초가 상한).
3. **§3.6-3**: 자체 provider를 쓰면 `langfuse.environment`는 resource가 아니라 span 속성으로 붙는다. resource는 반드시 명시 생성(§4.1-4).
4. **§3.6-9**: "경고"가 아니라 **활성화 거부**로 상향(위험 변수 6종).
5. **§3.8.3**: SIGTERM에서 `atexit`가 실행되지 않으므로 lifespan 콜백 flush가 **필수**.
6. **§3.8.2의 GIL 위험**: 미측정 → 측정됨(오버헤드는 export 스레드가 아니라 요청 경로의 span 생성).
7. **§3.4/§3.9**: 단계 지표를 루트 속성으로 이동(§4.3).
8. **outcome 분류**: `SystemFailure`만 `SYSTEM_FAILURE`, 도메인 요청 오류는 `REQUEST_ERROR`, `BaseException`(비-`Exception`)은 `CANCELLED`.
9. §2.4의 "추론"이던 항목(Langfuse exporter 경로에서 Sentry 헤더)은 **실측으로 확정**.

## 7. 재현 방법
```text
증거·하네스: ~/.cache/dask-m10-3-poc/{lib,tests,guard,evidence}   (원본 /tmp/m10-3-poc, 재부팅 시 소실)
venv:        uv venv /tmp/m10-3-poc/venv --python 3.12 && uv pip install langfuse==5.0.4 "openai>=2.9,<3" fastapi==0.115.14 starlette==0.46.2 pydantic==2.13.5 numpy==2.5.3 \
             python-multipart==0.0.32 "sentry-sdk[fastapi]==2.72.0" tzdata==2026.4 uvicorn==0.34.3 httpx==0.28.1 pytest==8.4.2 anyio==4.15.1
실행:        /tmp/m10-3-poc/lib/runner.sh /tmp/m10-3-poc/tests/<test>.py [VAR=val …]   (unshare -rn 안에서 실행)
부하:        tests/p09.py   MODE=off|ok|refuse|hang|s500|s401|s429|slow|tls|dns|nomask|noop|sample0  CONC=… DUR=… RATE=… PID=P-13 FLAT=1 EXPLICIT=0 ROOTONLY=1 WRAPONLY=1 GCOFF=1
```
주의: 하네스에서 `pkill -f <패턴>`을 쓰면 자기 셸이 종료된다(패턴이 명령행에 포함됨). PID로만 종료할 것.
