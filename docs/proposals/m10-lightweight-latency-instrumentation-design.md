# M10 — 경량 Latency 계측 설계 (표준 라이브러리 기반)와 Langfuse 도입 보류 사유

- 상태: **설계 제안(Draft)**, 2026-10-22. 이 문서를 쓰는 동안 저장소의 코드·의존성·설정을 바꾸지 않았고, commit/push도 하지 않았다.
- 결정(사용자): Langfuse 도입은 성능 오버헤드와 운영 복잡성 때문에 **보류**한다. ADR-019와 기존 PoC 문서는 **보존**한다. 별도 Observability SDK 없이 **Python 표준 라이브러리 기반 경량 Latency 계측**을 우선한다.
- 대상: `POST /api/v1/chat`의 E2E / Retrieval / Generation 지연, p50/p95 집계, 부하 시험용 측정 데이터. TTFT는 측정하지 않는다(스트리밍 미지원, ADR-019 D1).
- 표기: **[확인]** 저장소 코드/문서를 읽어 확인 · **[실측]** 이 호스트에서 프로토타입(저장소 밖)을 실행해 확인 · **[제안]** 설계 제안 · **[미확정]** 결정 필요.
- 프로토타입: 저장소 밖 `~/.cache/dask-m10-3-poc/lat-prototype/` (`lat_poc.py` 등). **저장소 코드가 아니며** 오버헤드·의미론 검증용이다(부록 A).

---

# 0. 요약

| 항목 | 내용 |
|---|---|
| 방식 | 요청별 가변 상자(`ContextVar`)에 단계 시간을 누적하고, 요청이 끝날 때 **구조화 로그 1건**(`chat latency`)을 기존 JSON 로거로 남긴다. 새 의존성·새 endpoint·새 프로세스 없음 |
| 연관 키 | 기존 `request_id`(`JsonFormatter`가 자동 부착). `X-Request-ID`·`request completed`·Sentry 태그와 동일 값 |
| 측정 | E2E는 기존 `started`를 재사용(로그 `duration_ms`와 같은 구간·같은 값), 단계는 `time.perf_counter()` 차이 × 1000 → ms(float, 소수 3자리) |
| N/A | 실행되지 않은 단계는 **필드 자체를 생략**한다. `INSUFFICIENT`·구조화·재생에서 `generation_ms`는 없다 |
| 경로 구분 | `route_kind` = `RAG` / `STRUCTURED` / `REPLAY`, `chat_outcome`, `llm_called` |
| 격리 | 모든 계측 호출은 예외를 삼키고 업무 로직의 반환·예외·흐름을 바꾸지 않음. 플래그 꺼짐 = 래퍼·상자·레코드 모두 없음 |
| Sentry | 변경 없음. 새 레코드는 INFO이고 `LoggingIntegration(level=None, event_level=None)`이라 이벤트·breadcrumb이 되지 않음 |
| 예상 오버헤드 [실측] | 동시성 1, 4회 무작위 블록: **p50 +0.175 ms(+1.5%), p95 +0.18 ms, p99 +0.18 ms, CPU +0.17 ms/요청**. e2e만 기록하는 최소형은 +0.08 ms(+0.7%). 참고: Langfuse flat 설계는 같은 조건에서 +1.6 ms |
| 변경 규모 | 신규 모듈 1 + 스크립트 1 + 수정 4파일(약 +120줄) + 시험. 의존성 변경 없음 |
| 권고 구현 순서 | ① 모듈+시험 → ② 미들웨어 e2e 레코드(플래그) → ③ 단계 래퍼 → ④ outcome/경로 → ⑤ 집계 스크립트 → ⑥ A/B·문서 → ⑦ 부하 시험 |
| 결정 필요 | §11 (D-a ~ D-h) |

---

# 1. 보존·현황 확인

| 항목 | 상태 [확인] |
|---|---|
| 브랜치 / HEAD | `feat/m9-sentry-observability` / `a21459e` |
| `origin/main` | `c21d5bb` (PR #73 병합). HEAD와 **트리 diff 없음**. 이번 단계에서 fetch하지 않았다(로컬에 있는 참조 기준) |
| 작업 트리 | 추적 파일 변경 없음. untracked 4개: `docs/adr/ADR-019-latency-observability-langfuse.md`(r2, Draft), `docs/proposals/m10-2-langfuse-poc-plan.md`, `m10-3-langfuse-poc-results.md`, `m10-3-5-perf-revalidation-plan.md` |
| 보존 | 위 4개 파일을 수정하지 않았다(이 문서는 새 파일). PoC 증거 131건·하네스는 `~/.cache/dask-m10-3-poc/`에 있다 |
| stash | `stash@{0}` (golden-v1-publication, 무관) 보존 |

---

# 2. Langfuse 도입 보류 사유 (문서화)

ADR-019와 PoC 문서는 그대로 두고, 보류의 근거를 여기에 기록한다. 증거는 [m10-3-langfuse-poc-results.md](m10-3-langfuse-poc-results.md)와 [ADR-019 r2](../adr/ADR-019-latency-observability-langfuse.md)에 있다.

| # | 사유 | 근거 |
|---|---|---|
| 1 | **성능 오버헤드**: 요청 경로의 SDK span 생성/갱신 비용이 크고, 마스크·내보내기·샘플링으로 줄지 않는다 | 동시성 1 closed-loop(ABBA): 전체 span 설계 p50 +4.4 ms(+40%)·p99 +23 ms, **flat 설계도 p50 +1.6 ms**. 포화 시 처리량 약 1/3(전체)·약 1/1.5(flat). `sample_rate=0`도 CPU 동일 |
| 2 | **운영 복잡성: 신규 의존성** | `langfuse` + `opentelemetry-*`(≥1.45) + `protobuf` + `requests` 등이 `uv.lock`에 새로 들어옴(현재 lock에 OTel 없음). 스레드 4개 상주 |
| 3 | **정보 유출 통제가 많이 필요** | `@observe` 입출력 기본 캡처, 예외 메시지·스택의 이벤트 전송(마스크로 못 막음), 위험 환경변수 6종(`OTEL_RESOURCE_ATTRIBUTES` 등), 프록시 환경변수가 내보내기 경로를 바꿈 — 모두 실측으로 재현. 통제 5종이 필수 |
| 4 | **기존 구성과의 상호작용** | Sentry 기본 통합이 `http.client` 요청에 `sentry-trace`/`baggage`를 붙여 Langfuse로 전송 → ADR-018 설정 변경(L-4) 필요 |
| 5 | **종료·장애 동작이 SDK에 의존** | uvicorn SIGTERM에서 `atexit` 미실행 → 명시 flush 콜백 필수. exporter가 재시도·큐 폐기·5초 종료 지연. 서비스 재시작이 곧 대화 손실(메모리 저장소)이라 롤백 비용이 큼 |
| 6 | **승인 항목이 많고 외부 전송 포함** | L-1(외부 SaaS로 전송, 한국 리전 없음)·L-2·L-3·L-4·L-5·L-6·L-7·L-8·L-9·L-10 모두 Open |
| 7 | **핵심 이점이 이번 목표에 불필요** | 이번 목표(E2E/Retrieval/Generation, p50/p95, 부하 시험 데이터)는 단계 트리 UI·토큰 비용 추적 없이 로그 한 줄로 충족된다 |
| 8 | **미검증 항목이 Cloud 승인 뒤에만 닫힘** | Langfuse에서 p50/p95 직접 산출, 과금 단위, 보존·삭제는 외부 전송 없이는 확인 불가 |

**재개 조건**(보류이지 폐기가 아니다): 단계 트리가 필요한 진단 요구, 토큰 비용 추적 요구, 다중 서비스(Phase 3 이후) 분산 추적 요구, 또는 승인 항목이 해소된 경우. 재개 시 [m10-3-5 재검증 계획](m10-3-5-perf-revalidation-plan.md)을 그대로 쓴다.

**PoC에서 이 설계로 가져오는 것**: (a) 가변 상자 `ContextVar`가 `BaseHTTPMiddleware`와 스레드풀 sync 핸들러를 건너 요청마다 정확히 공유됨(100 동시 요청 실측), (b) 단계 시간을 속성으로 모으는 flat 패턴, (c) outcome 분류(`SystemFailure`만 시스템 실패, 도메인 요청 오류는 구분), (d) nearest-rank 백분위 규약, (e) canary 기반 개인정보 시험 방식.

**문서 처리 제안 [미확정 — D-f]**: ADR-019의 상태 줄을 "Deferred"로 바꾸고 이 설계를 가리키는 한 줄을 더하는 것, 그리고 이 설계를 ADR-020 Draft로 승격하는 것은 ADR-019를 *수정*하게 되므로 사용자 확인 없이 하지 않았다.

---

# 3. 현황 분석 [확인]

## 3.1 요청 처리 흐름

```text
uvicorn → [InFlightMiddleware: PostgreSQL 저장소(serving_gate)일 때만]
 → RequestCorrelationMiddleware.dispatch           api/middleware.py:32   (request_id 생성·바인딩 :35, started :43, 로그 :48-57 / :60-69)
   → ServingGate → CORS → PublicAccess            api/app.py:274-293
   → router.chat  (sync def, 스레드풀)             api/v1/router.py:233-258
     → ChatUseCase.ask                            application/chat.py:161
        get_owned → begin_turn(claim) :205 → COMPLETED면 ReplayedTurn :208-214
        → _execute :225
            get_owned 재조회 + 맥락 선택 :245-253
            [구조화 분기] self._structured.answer(query) :260  → StructuredMealService.answer (structured_meal.py:332)
            AIPipeline.answer_question :277  (pipeline.py:122)
               contextualize :139 (이력 있을 때만 LLM 호출 ①)
               execute :157 → retrieve :161 → _screen :162 → decide :163 → generate :178 (SUFFICIENT면 LLM 호출 ②)
            project_assistant_result :281 → complete_turn :286
```

- `/chat`은 일반 `def`라 스레드풀에서 실행된다. 클라이언트 연결 종료를 처리하지 않으므로 서버는 끝까지 실행하고 답을 저장한다 [확인].
- 스트리밍은 없다. 응답은 `ChatResponse` 한 덩어리다 [확인].
- 구조화 경로는 NEIS 스냅샷 **캐시 파일만 읽는다**(요청 경로에서 NEIS 미호출). 그 포트는 **모든 질문에서 호출**되고 식단 질문이 아니면 `None`을 돌려 RAG로 진행한다 [확인] — 그래서 `structured_ms`는 "구조화가 실제로 답한 요청"에서만 기록해야 한다(§4.5).
- `AIPipeline`의 구성요소는 `build_stack`이 생성자로 주입한다(`wiring.py:752-766`). 맥락화와 생성이 같은 `llm`을 공유한다(`:717`, `:758`). `ChatUseCase`는 `build_chat_use_case`(`:437-463`)가 만들고 구조화 포트를 주입한다(`:462`).
- 시험이 `stack.retrieval`/`stack.generation`/`stack.pipeline`의 실제 클래스를 단정하고(`tests_app/test_wiring.py:178-179`), 평가 스크립트가 그 객체를 직접 쓴다 [확인]. 평가 경로(Phase 1 동결 대조군)는 이번 계측의 영향을 받지 않아야 한다(AGENTS.md §2).

## 3.2 기존 로깅 구조

- `dask.log.JsonFormatter`: 한 줄 JSON, `request_id`를 `ContextVar`에서 자동 부착, `extra`의 모든 비예약 키를 그대로 출력 [확인]. 형식은 `DASK_LOG_FORMAT`(json/text), 수준은 `DASK_LOG_LEVEL`(기본 INFO).
- 요청 상관: `RequestCorrelationMiddleware`가 서버에서 `uuid4().hex`를 만들고 인바운드 헤더는 신뢰하지 않는다. `ContextVar`가 `call_next`가 만드는 자식 태스크와 `anyio` 스레드로 복사된다 [확인, 실측으로 재확인].
- 질문·답변·근거·토큰·`turn_id`를 로그에 쓰지 않는 규약(NFR-S05, `chat.py:295`, `pipeline.py:100`) [확인].
- 현재 chat 요청 1건이 남기는 INFO 레코드: `query contextualized`, `evidence sufficiency decided`, `chat turn completed`(또는 `chat turn replayed`), `request completed` = **4줄**(+ 근거를 제거했을 때만 `evidence screened`) [확인].
- 기존 `request completed.duration_ms`가 곧 서버 E2E이다(같은 `started`, ms 소수 3자리). 단계 분해와 경로/outcome 구분은 현재 없다.

## 3.3 Sentry

- `init_sentry`: 오류만 전송. 트레이싱·프로파일·로그 전달 없음. `LoggingIntegration(level=None, event_level=None)`, `max_breadcrumbs=0`, `before_send=scrub_event`(허용 목록: 태그 `request_id`·`component`·`phase`만), `auto_enabling_integrations=False` [확인: `observability.py:155-217`].
- `RequestCorrelationMiddleware`가 `tag_request_id`로 같은 `request_id`를 Sentry 태그에 붙이고, `SystemFailure` 핸들러가 `capture_system_failure`를 부른다 [확인].
- 따라서 **새 INFO 로그 레코드는 Sentry 이벤트나 breadcrumb이 되지 않는다.** 이 설계는 Sentry 코드를 수정하지 않는다.

## 3.4 운영 로그 경로와 한계

- 서비스는 stdout/stderr를 journald로 보낸다(`deploy/systemd/dask.service.in:18-19`). `journalctl -u dask -o cat`이 JSON 줄을 그대로 준다.
- journald 속도 제한은 이 호스트에서 **기본값**(`RateLimitIntervalSec=30s`, `RateLimitBurst=10000`, 서비스별; 설정 파일 주석 상태, 유닛에 `LogRateLimit*` 없음) [확인]. 현재 RAG 요청이 4줄을 쓰므로 지속 약 **83 req/s**(10000/30/4)가 한도, `chat latency` 1줄을 더하면 약 **66 req/s**다. 일반 운영에서는 충분하지만 **부하 시험은 이 한도를 넘을 수 있고, 넘으면 측정 데이터가 조용히 유실**된다(§9.4).

---

# 4. 설계 [제안]

## 4.1 원칙

1. 표준 라이브러리만 쓴다(`time`, `contextvars`, `logging`). 새 의존성 없음.
2. 요청 경로에 I/O·락·네트워크를 추가하지 않는다. 비용은 `perf_counter` 호출, `ContextVar` 조회, 작은 dict 갱신, **로그 레코드 1건**.
3. 업무 로직의 반환값·예외·제어 흐름을 바꾸지 않는다. 계측 코드의 모든 예외는 삼킨다.
4. 모든 필드는 숫자 또는 고정 열거값이다. 문자열 입력을 그대로 받는 필드가 없다(허용 목록).
5. 플래그를 끄면 현재 동작과 바이트 단위로 같다(래퍼·상자·레코드 모두 없음).
6. 평가 경로(`stack.*` 필드, 벤치마크 스크립트)는 건드리지 않는다.

## 4.2 구성요소

```text
src/dask/latency.py   (신규, 표준 라이브러리만)
  _box: ContextVar[Box | None]                       # 요청별 가변 상자. 기본 None -> 모든 계측이 no-op
  class Box (slots): stages{}, route_kind, chat_outcome, llm_called, failed_stage
  class timed(name): __enter__/__exit__               # 상자가 있을 때만 perf_counter 두 번. 예외를 삼키지 않고(False 반환) 경과 시간 기록,
                                                      # 예외가 지나가면 failed_stage 기록. 내부 오류는 모두 삼킴
  start_request() -> token | None / end_request(token)   # 미들웨어가 사용
  emit(box, http_status, e2e_ms)                      # 허용 목록으로 필드 구성 -> logging.getLogger("dask.latency").info("chat latency", extra=...)
                                                      # 전체를 try/except로 감쌈
  wrap_stage(obj, key, method) / wrap_generation / wrap_structured / wrap_contextualizer / wrap_chat   # 얇은 위임 래퍼(wiring에서 사용)
```

- 상자는 **요청 1건당 1개**이고 한 요청의 단계는 순차(단일 스레드)라 락이 필요 없다. 요청 간에는 `ContextVar`로 격리된다(60 동시 요청 실측에서 교차 오염 0).
- `ContextVar`가 어떤 이유로 전파되지 않으면 `_box.get()`이 `None`이라 타이머는 no-op이 되고 해당 필드가 비게 될 뿐 요청은 정상이다(§4.7).

## 4.3 계측 위치 (what / where)

| 지표 | 시작 | 종료 | 위치 | 비고 |
|---|---|---|---|---|
| **`e2e_ms`** | `started = time.perf_counter()` (`middleware.py:43`, 기존) | `call_next` 반환 직후 | 미들웨어 `else`/`except` 분기 | 기존 `duration_ms` 계산식과 **같은 값 재사용**(한 번 계산해 두 레코드에 사용). 클라이언트·네트워크 시간 제외 |
| **`retrieval_ms`** | `RetrievalService.retrieve` 진입 (`pipeline.py:161` 호출 경계) | 반환 | `AIPipeline`에 주입하는 검색 래퍼 | `scripts/retrieval_latency.py`의 C 경계와 동일(임베딩+검색(+융합·리랭크) 포함). GPU는 어댑터가 `.cpu()`로 동기화하므로 추가 동기화 불필요 [확인: `transformers_adapter.py:306`, `transformers_bge.py:232`] |
| **`generation_ms`** | `GenerationService.generate` 진입 (`pipeline.py:178`) | 반환 | 생성 래퍼 | **`decision.status`가 `INSUFFICIENT`이면 LLM을 호출하지 않으므로 N/A** (프롬프트 구성+LLM+파싱을 포함, 사실상 LLM 호출 시간) |
| `contextualize_ms` (권장) | `QueryContextualizer.contextualize` 진입 (`pipeline.py:139`) | 반환 | 맥락화 래퍼 | **이력이 없으면(Case A) LLM 호출이 없으므로 N/A** |
| `sufficiency_ms` (권장, NFR-O03) | `decide` 진입 (`pipeline.py:163`) | 반환 | 충분성 래퍼 | μs 수준 |
| `structured_ms` | `StructuredAnswerPort.answer` 진입 (`chat.py:260`) | 반환 | 구조화 래퍼 | **`None` 반환(식단 아님)이면 기록하지 않음**(N/A). 답한 요청에서만 |
| `route_kind`, `chat_outcome`, `llm_called` | – | – | `ChatUseCase` 래퍼가 반환값에서 파생 | 아래 §4.5 |
| 파생 `other_ms` | – | – | **기록하지 않음**. 집계 시 `e2e_ms − 단계합`(저장·검증·직렬화·구조화 분류 시간 포함) | |

설계상 **지표는 TTFT를 만들지 않는다.** `pre_generation_ms` 같은 파생 지표도 이번 범위에 넣지 않는다.

## 4.4 로그 레코드 스키마

- 논리 이름 `dask.latency`, 메시지 `chat latency`, 수준 INFO, `request_id`는 `JsonFormatter`가 자동 부착.
- 대상: `POST /api/v1/chat` 요청 **모두**(성공·실패·재생·거부 포함). `/health` 등 다른 경로는 기록하지 않는다.

| 필드 | 타입 | 의미 | N/A 규칙 |
|---|---|---|---|
| `http_status` | int | 응답 상태 | 항상 |
| `e2e_ms` | float | 서버 E2E (ms, 소수 3자리) | 항상 |
| `route_kind` | `RAG` \| `STRUCTURED` \| `REPLAY` | 처리 경로 | 파이프라인 도달 전 거부/실패면 생략 |
| `chat_outcome` | `GROUNDED_ANSWER` \| `INSUFFICIENT_EVIDENCE` \| `STRUCTURED` \| `REPLAYED` | 도메인 결과 | 예외 종료면 생략(상태 코드로 분류) |
| `llm_called` | bool | 생성 LLM 호출 여부 | RAG에서만 |
| `retrieval_ms` | float | 검색 | RAG에서만 |
| `sufficiency_ms` | float | 충분성 판정 | RAG에서만 |
| `generation_ms` | float | 생성 | `llm_called=true`일 때만 |
| `contextualize_ms` | float | 맥락화 | 이력이 있어 LLM을 호출했을 때만 |
| `structured_ms` | float | 구조화 처리 | `route_kind=STRUCTURED`일 때만 |
| `failed_stage` | `contextualize_ms` \| `retrieval_ms` \| … | 예외가 지나간 단계의 키 | 실패 시에만. 예외 클래스·메시지는 기록하지 않음 |

필드는 **허용 목록**으로만 만든다(`**kwargs` 통과 없음). 스키마는 **추가만 허용**(기존 필드 의미 변경 금지). 예(실측 프로토타입 출력):

```json
{"message": "chat latency", "request_id": "…", "http_status": 200, "e2e_ms": 5.703, "route_kind": "RAG", "chat_outcome": "INSUFFICIENT_EVIDENCE", "llm_called": false, "retrieval_ms": 0.406, "sufficiency_ms": 0.02}
{"message": "chat latency", "request_id": "…", "http_status": 200, "e2e_ms": 2.439, "route_kind": "STRUCTURED", "chat_outcome": "STRUCTURED", "structured_ms": 1.524}
{"message": "chat latency", "request_id": "…", "http_status": 500, "e2e_ms": 1.241, "llm_called": true, "retrieval_ms": 0.177, "sufficiency_ms": 0.006, "generation_ms": 0.031, "failed_stage": "generation_ms"}
```

## 4.5 경로·outcome 분류

- `ChatUseCase` 래퍼가 `ask()` 반환값에서 파생한다: `ReplayedTurn` → `REPLAY/REPLAYED`, `execution is None` → `STRUCTURED/STRUCTURED`, 그 외 → `RAG/<response_type>`. 반환값만 읽으므로 `chat.py` 수정이 필요 없다.
- 집계 모집단(ADR-019 §3.9와 동일 규칙): `RAG`(`llm_called`로 다시 분리), `STRUCTURED`, **실패**(`http_status ≥ 500`), **제외**(`REPLAY`, 4xx). 실패는 성공 분포에 섞지 않는다.
- 4xx(도메인 요청 오류)와 5xx(`SystemFailure`, 미처리 예외)는 `http_status`로 구분한다. 응답 본문·예외 메시지는 보지 않는다.

## 4.6 N/A 처리 (요청 반영)

- "LLM을 호출하지 않는 요청의 Generation Latency는 N/A": `generation_ms` **필드 생략** + `llm_called=false`. 0.0으로 쓰지 않는다(0은 분포를 오염시킨다).
- 같은 원칙을 `contextualize_ms`(이력 없음), `structured_ms`(식단 아님), 단계 필드 전부(재생·거부)에 적용한다.
- TTFT는 정의·기록하지 않는다.

## 4.7 계측 장애 격리 (요청 반영)

| 위험 | 대응 | 실측 |
|---|---|---|
| 타이머 안의 시계/상자 오류 | `__enter__`/`__exit__` 전체를 `try/except Exception`으로 감싸 상자를 버리고 계속 | 시계(`perf_counter`)가 예외를 던져도 요청 200, 이후 정상 복귀 |
| 로그 방출 오류 | `emit`을 `try/except`로 감싸고 미들웨어의 응답 반환·원예외 재전파 경로 *뒤*에 둠 | 로거가 예외를 던져도 요청 200 |
| `BaseException`(취소 등) | `timed.__exit__`는 항상 `False`를 반환해 전파하고 경과만 기록 | – (시험으로 고정) |
| `ContextVar` 미전파 | `get()`이 `None` → no-op | 요청 밖(평가 경로)에서 래퍼가 위임·no-op |
| 래퍼가 속성을 가림 | `__getattr__` 위임. `stack.*` 필드는 실제 객체 그대로 | `retrieval.mode` 등 위임 확인 |
| 로그 핸들러 실패 | 표준 `logging`이 처리(`raiseExceptions`), 요청에는 영향 없음 | – |
| 플래그 | 꺼짐 = 래퍼·상자·레코드 없음 | §4.9 |

구조화 분류기(`StructStage`)처럼 업무 반환값을 쓰는 래퍼는 **원 반환값을 그대로 반환**하고 시간만 기록한다. 래퍼는 원 객체의 예외를 바꾸거나 삼키지 않는다.

## 4.8 개인정보·비밀 (요청 반영)

- 기록 필드가 숫자·고정 열거값뿐이므로 질문·답변·검색 문서·`owner_id`·`conversation_id`·`turn_id`·API 키·예외 메시지가 들어갈 경로가 없다.
- 검증 방식: canary(질문, 답변, owner, conversation/turn id, 문서 제목, LLM 오류 메시지, `OPENAI_API_KEY`)를 심고 `chat latency` 레코드 전체에서 검색 → 0건 (프로토타입 실측: canary 0, 키 집합이 허용 목록과 일치). 구현 시 시험으로 영구화한다.
- 변조 시험: 허용 목록 필터를 일부러 제거하면 시험이 실패해야 한다.

## 4.9 설정과 롤백

- `Settings.latency_log_enabled: bool` (env `DASK_LATENCY_LOG_ENABLED`, 기존 `flag()` 패턴: `true/false/1/0`, 그 밖은 기동 거부). 기본값은 **[미확정 — D-c]**. 꺼짐: `build_stack`/`build_chat_use_case`가 래퍼를 만들지 않고, 미들웨어가 상자·레코드를 만들지 않는다.
- 롤백: 플래그 끄고 재시작(**재시작은 메모리 저장소의 대화를 지운다** — 기존 운영 제약). 코드 롤백은 변경이 작아 revert로 충분하다.
- 선택: `dask.latency` 로거 수준을 `DASK_LOG_LEVEL`과 독립으로 INFO에 둘 수 있다. 루트가 WARNING이어도 이 레코드만 핸들러에 도달함을 실측했다(§3.4의 journald 한도를 줄이는 수단) **[미확정 — D-d]**.

---

# 5. 구현 옵션 비교

| 옵션 | 내용 | 변경 파일 | 실측 오버헤드(p50) | 장점 | 단점 |
|---|---|---|---|---|---|
| **M. 미들웨어만** | e2e와 `route_kind`(경로로 추정)만 기록 | `latency.py`, `middleware.py`, `app.py`, `config.py` | **+0.08 ms (+0.7%)** | 가장 작음, 단계 분해 불가지만 E2E·p50/p95 즉시 확보 | Retrieval/Generation 없음 |
| **B. wiring 래퍼 (권고)** | M + `AIPipeline`/`ChatUseCase`/구조화 포트에 넣는 **사본**에 얇은 래퍼 | M + `wiring.py` | **+0.175 ms (+1.5%)** | `dask.ai`·`dask.application` **미수정**(Phase 1 동결 대조군 보호), 플래그 꺼짐이면 완전 동일 | 위임 래퍼 관리(속성 위임 시험 필요) |
| **A. 인라인** | `pipeline.py`·`chat.py` 호출 지점에 `with timed(...)` | M + `pipeline.py`, `chat.py` | +0.18~0.20 ms | 가장 읽기 쉬움, 래퍼 없음 | 동결 대조군 파일을 수정, 평가 경로도 코드 경로가 바뀜 |

**권고: B** (단, 구현 1단계는 M부터). 근거: 비용은 A와 B가 같고(둘 다 약 +0.18 ms), 동결 대조군의 코드 경로를 건드리지 않는 쪽이 AGENTS.md §2의 제약과 맞다. A는 장기적으로 더 단순하므로 D-b에서 사용자가 고를 수 있다. 어느 쪽이든 단계 필드 정의와 로그 스키마는 같다.

---

# 6. 변경 대상 파일

| 파일 | 변경 | 규모(추정) | 옵션 |
|---|---|---|---|
| `src/dask/latency.py` (신규) | §4.2 전부 | 약 90줄 | M |
| `src/dask/api/middleware.py` | 채팅 요청에만 상자 생성(`start_request`), 기존 `started` 재사용으로 `e2e_ms` 계산해 `emit`, `finally`에서 해제. 생성자에 `latency_enabled` 키워드 | +약 20줄 | M |
| `src/dask/api/app.py` | `add_middleware(RequestCorrelationMiddleware, latency_enabled=…)` 한 줄 | +1줄 | M |
| `src/dask/composition_root/config.py` | `latency_log_enabled` 필드, 문서 주석, `load_settings` 매핑 | +약 8줄 | M |
| `src/dask/composition_root/wiring.py` | `build_stack`의 `AIPipeline(...)` 구성(`:752-766`)에서 플래그가 켜졌을 때만 래퍼 주입, `build_chat_use_case`(`:458-463`)에서 구조화 포트·`ChatUseCase` 래퍼 | +약 25줄 | B |
| `src/dask/log.py` 또는 `configure_logging` | (선택, D-d) `dask.latency` 로거 수준 독립 설정 | +약 3줄 | – |
| `scripts/latency_report.py` (신규) | 집계 도구(§9) | 약 150줄 | M |
| `tests_app/test_latency.py` (신규), `tests_app/test_latency_report.py` (신규) | §7 | 약 400줄 | – |
| `deploy/README.md`, `deploy/dask.env.example` | 변수·집계 방법·journald 한도 주의 | 문서 | – |

**수정하지 않는 것**: `src/dask/observability.py`(Sentry), `src/dask/api/errors.py`, `dask.ai`·`dask.application`·`dask.conversation`·`dask.knowledge`(옵션 B), API 스키마·라우터, 평가 스크립트, `pyproject.toml`/`uv.lock`(의존성 변경 없음).

---

# 7. 테스트 계획

기존 구성(`tests_app/test_api_v1.py`의 가짜 임베딩/LLM + 실제 스택)을 재사용한다.

**단위(`dask.latency`)**
- `timed`: 상자 없음 → no-op, 상자 있음 → 단계 누적(같은 키 합산), 예외 통과 시 `failed_stage` 기록 + 예외 전파, `BaseException` 전파.
- `emit`: 허용 목록 외 키 무시, N/A 필드 생략, 반올림 3자리.
- 장애: 시계/로거/상자가 예외를 던져도 호출자에게 예외가 새지 않음.
- 임포트: `dask.latency`는 표준 라이브러리만 import(`test_module_boundaries.py`에 항목 추가).

**통합(HTTP, `TestClient`)**
1. RAG 첫 질문: `retrieval_ms`·`generation_ms`·`sufficiency_ms`, `llm_called=true`, `contextualize_ms` 없음, `route_kind=RAG`.
2. 후속 질문: `contextualize_ms` 있음.
3. INSUFFICIENT: `generation_ms` 없음, `llm_called=false`.
4. 구조화: `structured_ms`만, `route_kind=STRUCTURED`, `retrieval_ms`/`generation_ms` 없음. 식단 아닌 질문(RAG)에서는 `structured_ms` 없음.
5. 재생(같은 `turn_id`): `route_kind=REPLAY`, 단계 없음.
6. 403/400/409: 레코드는 있고 단계·`route_kind` 없음.
7. LLM 실패(500): `failed_stage=generation_ms`, `chat_outcome` 없음, `http_status=500`.
8. 미처리 예외(500): 레코드 또는 `request failed` 로그와 `request_id` 일치.
9. `request_id` == 응답 `X-Request-ID` == `request completed`의 `request_id`; `e2e_ms` == `duration_ms`(같은 값).
10. 단계 합 ≤ `e2e_ms`.
11. `/health` 등 다른 경로: 레코드 없음.
12. 동시 60 요청: 레코드 60개, `request_id` 유일, 교차 오염 없음.
13. 플래그 꺼짐: 레코드 없음, 응답·헤더가 켜진 경우와 동일, `stack.pipeline`·`stack.retrieval` 클래스 동일(`test_wiring.py` 무회귀).

**개인정보**: canary(질문·답변·owner·`conversation_id`·`turn_id`·문서 제목/본문·`OPENAI_API_KEY`·LLM 오류 메시지)를 심어 `chat latency` 레코드와 같은 요청의 모든 로그 줄에서 새 필드로 인한 노출 0건. 변조 시험(허용 목록 제거 시 실패).

**Sentry 불변**: `tests_app/test_observability.py` 전체 무회귀. 추가: 캡처 transport로 chat 요청 처리 시 `chat latency` 때문에 이벤트/세션이 늘지 않음, 태그 집합 불변.

**집계 스크립트**: nearest-rank 알려진 벡터(`ceil(p/100·n)` 순위, `scripts/phase2_final_integrity.py::nearest_rank`와 동일 결과), `n<20`이면 p95 미보고, 모집단 분리, `request completed`와 조인한 `e2e_ms` 일치 검사, 레코드 누락 탐지.

**회귀 기준**: 전체 `tests_app`를 기준선 대비 비교(`scripts/ci/compare_junit_baseline.py`). main에는 이미 알려진 실패군이 있으므로(ADR-016/017 기록) "새 실패 0"으로 판정한다.

---

# 8. 예상 오버헤드 [실측]

저장소 밖 프로토타입(§부록 A)을 실제 uvicorn + 저장소 앱 스택에 붙여 측정했다. 조건: 동시성 1 closed-loop(코어가 계속 바쁨), 추적 코드 없는 B0 대비 4회 무작위 블록, 가짜 LLM 5 ms·임베딩 2 ms(CPU 비중이 큰 최악 워크로드), 로그는 INFO로 /dev/null, CPU 거버너 `powersave`.

| 구성 | p50 (범위) | Δp50 | Δp95 | Δp99 | Δ CPU/요청 |
|---|---|---|---|---|---|
| B0 (계측 없음) | 11.555 ms (11.522–11.602) | – | – | – | – |
| **M** (e2e 레코드만) | 11.637 | **+0.082 ms (+0.7%)** | +0.138 | +0.064 | +0.082 ms |
| **B** (래퍼 + 레코드) | 11.730 (11.696–11.754) | **+0.175 ms (+1.5%)** | +0.180 | +0.182 | +0.170 ms |
| A (인라인 모사, 별도 3회) | 11.72 | +0.18~0.20 ms | – | – | – |
| 참고: 상자+타이머만(레코드 없음) | 11.59 | +0.03~0.08 ms | – | – | – |
| 참고: Langfuse flat 설계 (M10-3) | 12.56 | +1.6 ms | +1.9 | +2.0 | +1.9 ms |
| 참고: Langfuse 전체 span (M10-3) | 15.39 | +4.4 ms | +5.2 | +23 | +4.6 ms |

- 비용의 구성: 상자·타이머 약 0.05 ms, **로그 레코드 1건 약 0.1 ms**, 나머지 래퍼 위임. 요소별 마이크로 벤치: `perf_counter` 쌍 약 0.12 µs, `ContextVar.get` 약 14 ns, `timed`(상자 있음) 약 0.21 µs → 요청당 5개 약 1 µs; JSON 레코드 포맷+방출 약 9 µs(null 스트림, 이 값은 실제 journald 쓰기를 포함하지 않음).
- 포화 부하(closed-loop 동시성 8·32): B0와 B의 처리량 차이가 **반복 간 잡음 안**(B0만 해도 n 4411 vs 3748)이라 용량 차이는 구분되지 않는다. 용량 판단에는 더 긴 측정이 필요하다(§9.3).
- 상대 비교: 실제 서비스에서 LLM 호출이 수백 ms 이상이면 +0.18 ms는 1% 미만이다. 이 절의 %는 LLM 5 ms 최악 워크로드 기준이다.
- **한계**: (a) 프로토타입이지 구현 코드가 아님(구현 후 같은 프로토콜로 재측정, §9.3), (b) 가짜 provider, (c) `powersave` 거버너, (d) 로그가 /dev/null이라 실제 journald 쓰기 비용(소켓 IPC)은 미포함 — 레코드 1건 추가로 로그량이 약 25% 늘어난다, (e) 단일 호스트에서 부하 생성기와 서버를 같은 코어 집합에서 실행.
- 오버헤드 *예산 수치는 정하지 않았다.* 구현 후 A/B에서 잡음 바닥과 함께 사용자가 정한다(D-g).

---

# 9. 집계와 부하 시험

## 9.1 집계 도구 `scripts/latency_report.py` [제안]

- 입력: JSON 줄 스트림(`journalctl -u dask -o cat --since … --until …` 또는 파일). 줄이 JSON이 아니거나 다른 메시지는 건너뛴다.
- 사용 레코드: `message == "chat latency"`. 보조: `request completed`(`http_path=/api/v1/chat`)와 `request_id`로 조인해 `e2e_ms` ≈ `duration_ms`(±0.001) 확인.
- 모집단: `RAG`(`llm_called` true/false 분리) · `STRUCTURED` · 실패(`http_status ≥ 500`) · 제외(`REPLAY`, 4xx; 건수만).
- 지표: `e2e_ms`, `retrieval_ms`, `sufficiency_ms`, `generation_ms`, `contextualize_ms`, `structured_ms`, 파생 `other_ms = e2e − Σ단계`. 모집단별로 값이 있는 레코드만으로 계산(N/A는 표본에서 제외).
- 백분위: **nearest-rank** — 오름차순 표본에서 1-기반 순위 `ceil(p/100·n)`의 값. 절사·보간 없음. p50, p95, (꼬리 확인용) p99, min/max/mean, `n`. **`n < 20`이면 p95를 보고하지 않는다.** 창 간 백분위를 평균내지 않고 원시 표본에서 다시 계산한다. 기존 규약(`scripts/retrieval_latency.py`, `phase2_final_integrity.py`)과 같다.
- 출력: 표(텍스트), `--json`, `--csv`(원시 표본). 실행 환경(`DASK_ENVIRONMENT` 등 레코드에 없는 정보)은 사용자가 파일명/인자로 붙인다.
- 무결성 검사: 레코드 수 vs `request completed`(chat) 수 불일치 → 유실 경고(journald 속도 제한 의심), `e2e_ms` 불일치, 허용 외 필드 발견(스키마 이탈) → 비정상 종료 코드.

## 9.2 계측 전후 성능 비교 (A/B) 프로토콜 [제안]

1. **같은 빌드에서 플래그만 바꾼다**(`DASK_LATENCY_LOG_ENABLED` on/off) — 코드 차이를 배제.
2. 기준선 B0 = 플래그 꺼짐. 비교군 = 켜짐(M 또는 B).
3. 부하: closed-loop 동시성 1/8/32(용량·CPU), open-loop(고정 도착률, 지연은 *예정 도착 시각* 기준)는 지연 판단. 두 모드를 섞어 해석하지 않는다(규칙은 [m10-3-5 재검증 계획](m10-3-5-perf-revalidation-plan.md) §4).
4. 워밍업 20초 폐기, 측정 ≥ 90초, 반복 ≥ 5회, 반복 블록 안에서 순서 무작위화(시드 기록), 인접 실행 사이 쿨다운.
5. 분석: 같은 블록 내 짝지은 차이(Δp50/Δp95/Δp99, CPU/요청), 중앙값과 범위, B0-vs-B0 짝으로 **잡음 바닥** 산출. 차이가 잡음 바닥 이하이면 "구분 불가".
6. 호스트 조건 기록: CPU 거버너·코어 MHz·loadavg. 거버너 고정은 서버 설정 변경이므로 승인 없이 하지 않는다(기록만).
7. 서버 지표와 클라이언트 지표를 `X-Request-ID`로 조인(부하 생성기가 응답 헤더를 기록): `클라이언트 지연 − e2e_ms`가 큐잉/네트워크 시간이다. 이것이 open-loop 측정의 보정 근거다.

## 9.3 구현 후 재측정

이 문서의 §8은 프로토타입 값이다. 구현이 끝나면 위 프로토콜을 **구현 코드로** 같은 하네스(`~/.cache/dask-m10-3-poc/`의 부하 생성기·수신기 기법을 재사용)로 재실행하고, 결과를 별도 문서에 기록한다. 이때 합격 기준값은 D-g에서 정한다.

## 9.4 부하 시험 시 데이터 유실 방지 [제안]

| 위험 | 대응 |
|---|---|
| journald 속도 제한(§3.4): 지속 약 66 req/s 초과 시 조용한 유실 | (a) 시험 중 `DASK_LOG_LEVEL=WARNING` + `dask.latency`만 INFO(D-d)로 줄이면 한도가 약 333 req/s로 올라간다. (b) 비-systemd 프로세스로 stderr를 파일로 받아 시험(스테이징). (c) journald 한도를 올리는 drop-in은 **서버 설정 변경이라 승인 필요** |
| 서버 측 유실 탐지 | 집계 도구가 클라이언트 요청 수·서버 `request completed` 수·`chat latency` 수를 비교 |
| 시험 환경 | 실제 provider(GPU 임베딩·OpenAI)는 비용·키가 걸리므로 (i) 가짜 provider 앱으로 *계측 오버헤드*를, (ii) 스테이징에서 소량의 실제 요청으로 *단계 분포*를 따로 얻는다 [미확정 — D-h] |
| 로그 보존 | 시험마다 `journalctl … -o cat > run-<ID>.jsonl`로 원시 파일을 보존하고 해시를 기록 |

---

# 10. 구현 순서 [제안]

각 단계는 작은 변경(별도 브랜치, `origin/main`에서 분기, 사용자가 commit)으로 나눈다. 단계마다 기존 `tests_app` 무회귀(§7).

| 단계 | 내용 | 산출 | 종료 조건 |
|---|---|---|---|
| **L-0** | 결정 D-a~D-h, 범위 확인(AGENTS.md 현재 작업 범위 밖 여부) | 결정 기록 | 사용자 승인 |
| **L-1** | `src/dask/latency.py` + 단위·경계 시험 | 모듈, 시험 | 장애 격리·N/A·임포트 시험 통과 |
| **L-2** | 플래그(`config.py`) + 미들웨어 e2e 레코드(옵션 M) + 시험(1~2개 통합) | 미들웨어 변경 | `request_id`·`e2e_ms==duration_ms`·플래그 꺼짐 동일성·Sentry 불변 시험 통과, **A/B (M) 실행** |
| **L-3** | wiring 래퍼(옵션 B): retrieval/sufficiency/generation/contextualize/structured | `wiring.py` | 시나리오 1~5·13 통과, `test_wiring.py` 무회귀 |
| **L-4** | `ChatUseCase` 래퍼: `route_kind`/`chat_outcome`/`llm_called`/`failed_stage` | `wiring.py` | 시나리오 6~8 통과 |
| **L-5** | `scripts/latency_report.py` + 시험 | 스크립트 | 알려진 벡터·조인·유실 탐지 통과 |
| **L-6** | A/B (구현 코드로, B) + `deploy/README.md`/`dask.env.example` | 결과 문서, 배포 문서 | 잡음 바닥 대비 차이 보고, 롤백 절차 기재 |
| **L-7** | 부하 시험 하네스(open-loop 스케줄러, `X-Request-ID` 기록) + 시험 실행 절차 | 스크립트/문서 | 유실 0 확인, 클라이언트-서버 조인 |

L-1~L-2만으로도 E2E p50/p95를 얻을 수 있다(옵션 M). L-3 이후 단계 분해가 추가된다.

---

# 11. 결정 필요 항목과 위험

## 11.1 결정 필요

| ID | 항목 | 권고 |
|---|---|---|
| D-a | 별도 레코드(`chat latency`) vs 기존 `request completed` 확장 | **별도 레코드**: 기존 NFR-O02 레코드 스키마 불변, 플래그로 독립 제어. 대가: 로그량 +약 25% |
| D-b | 옵션 B(wiring 래퍼) vs 옵션 A(인라인) | **B**(동결 대조군 코드 미수정). 비용은 동일 |
| D-c | `latency_log_enabled` 기본값 | 구현·A/B 검증 후 **켜짐**을 권고(오버헤드 +1.5%). 그 전까지는 꺼짐으로 배포 |
| D-d | `dask.latency` 로거 수준을 `DASK_LOG_LEVEL`과 독립으로 둘지 | 부하 시험/운영 로그량 관리에 유용. 권고: 도입 |
| D-e | `contextualize_ms`·`sufficiency_ms` 포함 | **포함**(NFR-O03, 비용 미미) |
| D-f | ADR-019 상태 "Deferred" 표기, 이 설계의 ADR-020 승격 | 사용자 확인 후 문서 작업(ADR-019 수정 포함) |
| D-g | 오버헤드 합격 기준(절대 ms/상대 %/처리량) | 구현 후 A/B의 잡음 바닥을 보고 결정(m10-3-5 §5 후보 비교 재사용). 지금은 수치 미확정 |
| D-h | 부하 시험 환경(가짜 provider vs 스테이징 실제 provider) | 오버헤드는 가짜, 단계 분포는 스테이징 소량 |
| (범위) | 이 작업은 AGENTS.md의 "현재 작업: Phase 2" 밖의 운영 관측성 작업 | 사용자 범위 승인(이미 요청으로 지시됨 → 확인 기록) |

## 11.2 위험

| 위험 | 평가 | 완화 |
|---|---|---|
| journald 유실(§3.4, §9.4) | 부하 시험에서 현실적 | 유실 탐지, D-d, 파일 수집 |
| `ContextVar` 전파가 Starlette/anyio 버전에 의존 | 현재 스택에서 실측 확인(60~100 동시 요청). 깨지면 필드가 비고 요청은 정상 | 동시성 시험을 영구 고정, 필드 누락률 모니터 |
| 래퍼 위임 누락 | `AIPipeline`이 쓰는 속성만 위임하면 되고 `stack.*`는 실제 객체 | 속성 위임 시험, `test_wiring.py` |
| 스키마가 사실상 계약이 됨 | 집계 도구·대시보드가 의존 | 추가만 허용, 스키마 테스트 |
| 단계 경계 해석 차이 | retrieval은 벤치마크 C와 동일하게 정의, generation은 프롬프트·파싱 포함 | §4.3에 정의 고정 |
| 구조화 분류 시간(비식단 질문) | `structured_ms`에 포함하지 않아 `other_ms`로 흡수 | 필요 시 `route_ms`를 후속 추가 |
| 프로토타입 수치와 구현 수치의 차이 | 프로토타입은 PoC 래퍼 | L-6에서 구현 코드로 재측정 |
| (참고, 별건) Sentry 기본 통합이 `http.client` 외부 요청에 `sentry-trace`/`baggage`를 붙임 | 현재 요청 경로에 `http.client` 외부 호출이 없어 드러나지 않음. 이 설계와 무관 | ADR-018 후속 항목으로 별도 추적(`trace_propagation_targets=[]`) |

---

# 부록 A. 프로토타입 검증 결과 (저장소 밖)

위치: `~/.cache/dask-m10-3-poc/lat-prototype/` (`lat_poc.py`, `lat_micro.py`, `lat_ab.py`, `lat_func.py`, `run2.sh`, 원시 결과 `ab4.jsonl`, `func.out`). 실행 환경: M10-3의 격리 venv(`/tmp/m10-3-poc/venv`), `unshare -rn`(loopback만), 저장소는 `PYTHONPATH`로 읽기 전용 import, 외부 연결 없음.

**기능 검증 18개 모두 통과** (`lat_func.py`):
레코드 1건/요청 · `request_id`==헤더 · `e2e_ms`==`request completed.duration_ms` · RAG(검색·충분성·생성 있음, 맥락화 N/A) · 후속(맥락화 있음) · INSUFFICIENT(생성 N/A, `llm_called=false`) · 구조화(`structured_ms`만) · 재생(단계 없음) · 403(단계·경로 없음) · LLM 실패(`failed_stage=generation_ms`) · 단계 합 ≤ e2e · canary 0 · 필드 허용 목록 일치 · 동시 60 요청 유일·완전 · 로거 예외 시 요청 200 · 시계 예외 시 요청 200 · 장애 후 복구 · 요청 밖 호출 no-op+속성 위임.

**검증 중 발견해 설계에 반영한 것**: (1) 구조화 포트가 *모든 질문*에서 호출되므로 `structured_ms`를 "답한 요청"에서만 기록(§4.3). (2) 맥락화는 이력이 없으면 LLM을 호출하지 않으므로 N/A(§4.3). (3) 계측 오류 격리는 `__enter__`까지 감싸야 한다(초기 프로토타입은 `__enter__`가 시계 예외를 막지 못했음). (4) 옵션 A 모사에서 원본 INFO 로그 2줄을 빠뜨리면 B0보다 빨라 보인다 — 비교는 원본 로그를 보존한 형태로만 유효.

**재현**: `PYTHONPATH=/tmp/m10-3-poc/lib:<proto>:<repo>/src:<repo> /tmp/m10-3-poc/venv/bin/python lat_func.py` (netns는 `run2.sh` 참조). `/tmp`는 재부팅 시 사라지므로 venv는 M10-3 문서의 설치 명령으로 다시 만든다.
