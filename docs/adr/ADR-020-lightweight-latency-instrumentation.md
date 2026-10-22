# ADR-020 — Lightweight Chat Latency Instrumentation (M10)

# 1. Status

```
Decision status: Proposed (draft, 2026-10-22). 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: E2E 레코드(L-1/L-2)는 PR #74, RAG 단계 시간 4종(§3.7; 설계의 L-3 중 `structured_ms`를 뺀 부분)은 PR #75, 집계 CLI `scripts/latency_report.py`(§3.8; 설계의 L-5)는 PR #76으로 `main`에 병합되었다. 구현 코드로의 오버헤드 A/B(L-4/L-6)는 하네스 `scripts/latency_overhead_ab.py`로 실행했고 결과를 [결과 문서](../proposals/m10-latency-overhead-ab-results.md)에 기록했다(§6, 이 슬라이스는 커밋되지 않았다). `llm_called`·`failed_stage`·`structured_ms`는 구현하지 않았다. **journald 경유 검증(M10-L5)** 은 사용자 단위 서비스로 8회 실행했고 판정은 **INCONCLUSIVE**(FAIL 없음; L1 p50의 잡음 바닥 초과, D 손실 탐지는 실측 안 함)이다. 결과는 [결과 문서](../proposals/m10-journald-validation-results.md), 설계와 합격 기준은 [설계 문서](../proposals/m10-journald-validation-design.md)(§6, §7 L-7, §8, §9).
Production activation: 허가되지 않았다. 기본값은 꺼짐이며, 켜는 것은 별도 결정이다(§8 R-3).
```

- 번호: ADR-020. ADR-019(Langfuse)는 같은 날 Deferred로 보류되었다(ADR-019 §11). 이 ADR이 그 목표를 대신 맡는다.
- 범위: **`POST /api/v1/chat`의 서버 측 E2E 지연을 요청당 구조화 로그 1건으로 남기는 방법과, 절대 남기지 않는 것.** 이후 단계(Retrieval/Generation 등)는 §7의 로드맵으로만 정한다.
- 범위 밖: TTFT와 스트리밍(스트리밍 미구현, ADR-019 D1), `structured_ms`·`llm_called`·`failed_stage`, 외부 전송, 대시보드·알림, Sentry(ADR-018 소유, 변경 없음).
- 설계 소유: 상세 근거·프로토타입 측정·부하 시험 프로토콜은 [m10-lightweight-latency-instrumentation-design.md](../proposals/m10-lightweight-latency-instrumentation-design.md)가 소유한다. 이 ADR은 결정과 구현 상태만 둔다.
- 이름 주의: corpus-manifest-spec의 `M10`(Raw Source Integrity 검증 규칙)과 무관하다.

표기: **[검증-시험]** 이 저장소의 시험으로 확인 · **[설계-실측]** 설계 문서의 저장소 밖 프로토타입 실측(구현 코드로 재측정하지 않음) · **[제안]** · **[승인필요]**.

---

# 2. Context

- 서버가 이미 측정하는 E2E: `RequestCorrelationMiddleware`가 `time.perf_counter()`로 `started`를 잡고 `request completed.duration_ms`로 기록한다. 이 값이 곧 서버 E2E다(클라이언트·네트워크 시간 제외). 경로 구분(RAG/구조화/재생)과 결과(근거 충분 여부)는 로그에 없다. **[검증-저장소]**
- `request_id`는 서버가 생성하고 `JsonFormatter`가 모든 레코드에 자동 부착한다. `X-Request-ID`·Sentry 태그와 같은 값이다.
- 질문·답변·근거·토큰·`turn_id`를 로그에 쓰지 않는 규약이 있다(NFR-S05).
- Sentry는 `LoggingIntegration(level=None, event_level=None)`, `max_breadcrumbs=0`이라 INFO 로그가 이벤트·breadcrumb이 되지 않는다(ADR-018). **[검증-저장소]**
- Langfuse 도입은 보류되었다(ADR-019 §11). 이번 목표는 SDK 없이 로그 한 줄로 충족된다.

---

# 3. Decision

## 3.1 방식

- 표준 라이브러리만 쓴다(`time`, `contextvars`, `logging`). 신규 의존성·endpoint·프로세스 없음. `pyproject.toml`/`uv.lock` 변경 없음.
- `RequestCorrelationMiddleware`가 chat 요청에만 요청별 가변 기록(`dask.latency.RequestLatency`)을 `ContextVar`로 연다. 기존 `started`를 재사용해 `duration_ms`를 **한 번** 계산하고, 그 값을 기존 `request completed` 레코드와 새 레코드가 함께 쓴다(두 번째 시계 읽기 없음).
- 핸들러(`router.chat`)가 `ask()` 반환값에서 도메인 결과 이름 하나를 기록 객체에 적는다. `ChatUseCase`·`AIPipeline`·`dask.ai`·`dask.application`은 수정하지 않는다(Phase 1 동결 대조군과 평가 경로 보호, AGENTS.md §2).
- 요청이 끝나면 `dask.latency` 로거로 `chat latency` INFO 레코드 **1건**을 낸다. `request_id`는 `JsonFormatter`가 붙인다.

## 3.2 레코드 스키마 (허용 목록, 추가만 허용)

| 필드 | 타입 | 의미 | 생략 규칙 |
|---|---|---|---|
| `http_status` | int | 응답 상태 | 항상 |
| `e2e_ms` | float | 서버 E2E(ms, 소수 3자리). `request completed.duration_ms`와 같은 값 | 항상 |
| `chat_outcome` | `GROUNDED_ANSWER` \| `INSUFFICIENT_EVIDENCE` \| `STRUCTURED` \| `REPLAYED` | 도메인 결과 | 예외·거부 종료면 **필드 생략**(상태 코드로 분류) |
| `contextualize_ms` | float | §34 맥락화 제공자 호출 시간(ms) | 이력이 없어 호출이 없으면 **생략** |
| `retrieval_ms` | float | 검색 시간(ms) | 검색이 실행되지 않으면 **생략** |
| `sufficiency_ms` | float | 근거 충분성 판정 시간(ms) | 판정이 실행되지 않으면 **생략** |
| `generation_ms` | float | 답변 생성 제공자 호출 시간(ms) | 호출이 없으면(근거 부족·구조화·재생·거부) **생략** |

- 단계 필드는 `e2e_ms`와 같은 단위·자릿수(ms, 소수 3자리)이고, 해당 단계가 **실행되지 않으면 0.0이 아니라 필드가 없다**(0은 분포를 오염시킨다). 기존 세 필드의 이름·의미는 바뀌지 않았다(추가만).
- 필드는 `dask.latency._FIELDS` 허용 목록으로만 만든다. 값은 숫자 또는 위 고정 단어뿐이고, 알 수 없는 값은 쓰지 않고 버린다. 문자열 입력을 그대로 받는 필드는 없다.
- 기록하지 않는 것: 사용자 질문, 답변, 문서 제목·본문, 근거, `owner_id`, `conversation_id`, `turn_id`, API 키, 예외 클래스·메시지, 요청·응답 헤더.
- 예시:

```json
{"chat_outcome": "GROUNDED_ANSWER", "e2e_ms": 0.843, "http_status": 200, "level": "INFO", "logger": "dask.latency", "message": "chat latency", "request_id": "75db99a9c1b24585a72fcaa37473bb36", "timestamp": "2026-10-22T11:07:49+0900"}
```

## 3.3 대상과 비대상

- 대상: `POST /api/v1/chat` **모든** 응답(성공·재생·거부·실패). 처리되지 않은 예외는 `request failed`와 같은 `duration_ms`로 `http_status=500`을 기록한다.
- 비대상: `/health`, 대화·문서 endpoint, chat 경로에 대한 GET 등 다른 메서드. 요청 태스크가 취소(`BaseException`)되면 레코드를 쓰지 않는다: 미들웨어가 `Exception`만 잡으므로 `request completed`/`request failed`도 같은 경우에 없다. 미들웨어를 직접 호출해 취소를 주입하는 시험으로 고정했다(레코드 없음, 취소 전파, 컨텍스트 해제). **클라이언트 연결 종료가 실제 서버에서 이 경로를 만드는지는 확인하지 않았다.**

## 3.4 설정과 로거

- `Settings.latency_log_enabled: bool` (`DASK_LATENCY_LOG_ENABLED`, 기존 `flag()` 패턴: `true/false/1/0`, 그 밖은 기동 거부). **기본 꺼짐.**
- 꺼짐: 기록 객체를 만들지 않고 레코드를 쓰지 않는다. 기존 로그는 변하지 않는다. **[검증-시험]**
- `dask.latency` 로거는 루트 수준과 **별도로 관리**한다: 켜짐이면 INFO로 고정(`DASK_LOG_LEVEL=WARNING`이어도 이 레코드는 나온다 — 부하 시험 중 로그량 관리 수단), 꺼짐이면 수준을 지정하지 않아 루트를 상속한다(`configure_logging(latency_enabled=…)`, 반복 호출 시 복원).
- 필드를 담으려면 `DASK_LOG_FORMAT=json`이어야 한다. `text`이면 다른 `extra` 필드와 마찬가지로 메시지만 나온다.

## 3.5 장애 격리

모든 계측 진입점(`start`, `close`, `emit`, `record_chat_outcome`)은 `Exception`을 삼키고 업무 로직이 분기하는 값을 돌려주지 않는다. `emit`은 기존 `request completed`/`request failed` 로그 **뒤**, 응답 반환·원예외 재전파 **앞**에서 호출되며 예외를 내지 않는다(`close`는 `finally`). `ContextVar`가 쓸 수 없으면 `start`가 `None`을 돌려주고 요청은 레코드 없이 정상 처리된다. **[검증-시험]** (로그 sink 실패, ContextVar 실패, 잘못된 값)

## 3.6 Sentry

변경 없음. `observability.py`는 수정하지 않았다. 새 레코드는 INFO라 이벤트·breadcrumb·세션이 되지 않는다. **[검증-시험]** (캡처 transport: 성공 chat 2건 + 레코드 2건에서 전송 항목 0; 공급자 실패 1건의 이벤트 형태가 플래그 on/off에서 같음)

## 3.7 단계 경계와 설치 위치

설치는 Composition Root(`wiring.build_stack` → `_pipeline_stages`)에서 한다. `dask.ai`·`dask.application`은 수정하지 않았다. `AIPipeline`이 생성자로 받는 협력 객체를 `latency_log_enabled`가 켜졌을 때만 **파이프라인용 사본**으로 바꾼다. `RetrievalStack`의 필드(`retrieval`, `generation`, `sufficiency` 등)는 실제 객체 그대로이고, 꺼짐이면 기존과 같은 객체를 넘긴다(`pipeline._retrieval is stack.retrieval`).

| 지표 | 시작 | 종료 | 설치 방식 |
|---|---|---|---|
| `contextualize_ms` | `LLMPort.generate` 진입(맥락화 프롬프트) | 반환(예외면 예외 통과 시) | `QueryContextualizer(timed LLM)` |
| `retrieval_ms` | `RetrievalService.retrieve` 진입 | 반환 | `RetrievalService` 대역(위임 프록시) |
| `sufficiency_ms` | `EvidenceSufficiencyPolicy.decide` 진입 | 반환 | 정책 대역(위임 프록시) |
| `generation_ms` | `LLMPort.generate` 진입(답변 생성 프롬프트) | 반환(예외면 예외 통과 시) | `GenerationService(timed LLM)` |

- 두 제공자 단계는 **같은 제공자 객체에 단계별로 다른 래퍼 하나씩**을 씌운다. 그래서 한 호출이 두 지표에 들어갈 수 없고(중복 집계 불가), 호출이 없는 단계(이력 없음, 근거 부족)는 판단 코드 없이 구조적으로 기록이 없다.
- **설계 문서 §4.3과 다른 점**: 설계는 `generation_ms`를 `GenerationService.generate` 경계(프롬프트 구성·파싱 포함)로 정의했다. 이번 요청은 "실제 생성 호출만"이라 제공자 호출(`LLMPort.generate`)로 좁혔다. 프롬프트 구성, 출력 파싱·검증, 인용 구성, 근거 필터(evidence screen), 단계 사이 로깅, 결과 객체 생성, 저장, 직렬화는 어느 지표에도 들어가지 않고 `e2e_ms − Σ단계`(파생 `other_ms`)로 남는다. 제공자 어댑터의 재시도·대기는 호출 시간에 **포함**된다.
- 실패한 요청: 실행된 단계는 시간이 남는다(실패한 호출은 실패까지의 시간). 5xx 레코드의 단계 값은 성공 분포에 섞지 않는다. 어느 단계에서 실패했는지를 가리키는 `failed_stage`는 아직 없다.
- 단계 시간은 한 요청 안에서 순차 실행되므로 락이 없다. 상자는 요청마다 하나다.
- 시계가 실패하거나 기록 객체가 실패하면 그 단계 값만 빠지고 응답은 달라지지 않는다.
- 단계 값은 숫자뿐이고 단계 이름은 고정 집합(`_STAGES`)이다. 알 수 없는 이름은 `timed_stage`가 거부하고, 기록 객체가 버린다.

## 3.8 집계 도구 `scripts/latency_report.py`

표준 라이브러리만 쓰는 CLI다. 서버 코드와 요청 처리 로직은 수정하지 않았고(`src/` 변경 없음), 서버가 쓰는 허용 목록과의 일치는 시험이 고정한다. 사용법은 `deploy/README.md` "Chat latency records".

```bash
python scripts/latency_report.py run.jsonl [more.jsonl | -] [--expected-count N] \
        [--format table|json] [--population 2xx|all] [--by-outcome]
```

- **입력**: JSON-lines(`journalctl -u dask -o cat` 출력 또는 파일, `-`는 stdin). `logger=dask.latency` 이고 `message=chat latency` 인 레코드만 쓴다. 다른 JSON 레코드, JSON이 아닌 줄, 빈 줄은 무시하고 건수만 센다.
- **지표**: `e2e_ms`, `contextualize_ms`, `retrieval_ms`, `sufficiency_ms`, `generation_ms` 각각 `count`, `mean`, `p50`, `p95`, `max`(단위 ms, 소수 3자리 반올림). 지표마다 표본 수가 다르다.
- **백분위수 정의**: nearest-rank. 오름차순 표본의 1-기반 순위 `ceil(p/100 · n)`의 값이다. 보간·절사·이상치 제거 없음. `scripts/retrieval_latency.py`, `scripts/phase2_final_integrity.py`와 같은 규약이다. **n < 20이면 p95를 보고하지 않는다**(최댓값의 다른 이름이 되기 때문; `null`과 사유를 출력). 창(window) 사이의 백분위수를 평균내지 않는다: 창 전체의 원시 레코드를 한 번에 넣는다.
- **N/A**: 실행되지 않은 단계는 레코드에 필드가 없고, 해당 지표의 표본에서 **제외**한다(0 ms로 세지 않는다). 실제 0.0 값은 표본이다.
- **모집단**: 기본은 HTTP 2xx 레코드다(4xx·5xx는 제공된 답이 아니라 분포를 왜곡한다). `--population all`은 유효 레코드 전부. 건수는 항상 HTTP 2xx/4xx/5xx/기타와 `chat_outcome`별(없으면 `(none)`)로 센다. JSON에는 두 모집단과 `chat_outcome`별 지표가 모두 들어간다.
- **무효 레코드**: 필수 필드(`request_id`, `http_status`, `e2e_ms`) 누락, `request_id` 비문자열·빈 값, `http_status`가 정수가 아니거나 100–599 밖, 음수·NaN·±Infinity·비숫자(문자열, null, bool, 배열) 지연값, 알 수 없는 `chat_outcome`, 허용 목록 밖 필드, 그리고 `chat latency`/`dask.latency`를 담고 있지만 JSON이 아닌(잘린) 줄. 무효 레코드는 **모든 통계에서 제외**하고 사유별 건수와 위치(`입력번호:줄번호`, 사유당 최대 5개)를 보고한다.
- **신뢰성 검사**(하나라도 실패하면 종료 코드 1): 무효 레코드 0건, `request_id` 중복 0건, 단계 합 ≤ `e2e_ms`(+0.005 ms 반올림 허용; 어긋나면 어떤 단계가 두 번 집계된 것), 유효 레코드 1건 이상, `--expected-count N`이 있으면 유효 레코드 수 == N. 중복이 있어도 통계는 계산하지만 결과는 신뢰 불가로 표시한다.
- **출력**: 터미널 표 또는 `--format json`(`unit`, `percentile_method`, 표본 수, 검사별 `pass|fail|not_checked`, `log_loss_verified`, `limitations` 포함). `request_id` 값과 원본 줄은 어디에도 출력하지 않는다. 허용 외 필드의 **이름**은 식별자 형태일 때만 보여 준다(값은 절대 아님).
- **종료 코드**: 0 신뢰 가능, 1 검사 실패, 2 입력 읽기·인자 오류.

### 로그 유실 검증의 한계

- 유실은 `--expected-count`와의 비교로만 확인한다. 옵션이 없으면 "유실을 검증하지 않았다"고 출력하고(`log_loss_verified=false`), 완전하다고 주장하지 않는다.
- 일치는 "유효 레코드 수 = 사용자가 준 N"만 뜻한다. N이 맞는지는 도구가 알 수 없다. N은 서버가 응답한 모든 `POST /api/v1/chat`(거부·재생 포함)이어야 하고, `/health` 등은 제외해야 한다.
- 응답 전에 취소된 요청은 레코드를 쓰지 않는다(§3.3). 클라이언트 중단이 있었다면 정상이어도 N보다 적다.
- 도구는 `request completed` 줄과 교차 검증하지 않는다(요구 범위 밖). journald 속도 제한이 `dask.latency`와 `request completed`를 같은 비율로 버리지 않는다는 보장도 없다. 교차 검증은 이후 단계 후보다.
- 위 검사는 형식·중복·산술 불변식만 확인한다. 값이 *정확한지*(예: 시계 문제)는 확인하지 못한다.

---

# 4. 이 슬라이스가 설계(옵션 B)와 다른 점

설계 문서는 옵션 B(wiring 래퍼)를 권고하고 `chat_outcome`을 `ChatUseCase` 래퍼가 파생하도록 했다(L-4). 이번 슬라이스는 E2E만 구현하므로 래퍼를 만들지 않고, 같은 값을 **라우터에서 한 줄**(`record_chat_outcome`)로 기록한다.

- 장점: `wiring.py`·`ChatUseCase` 미변경, `create_app(chat=…)`으로 주입된 객체에도 적용된다.
- 대가: API 계층의 파일(`router.py`) 한 줄이 생겼다(켜지지 않으면 `ContextVar` 조회 1회).
- 단계 시간(§3.7)은 설계대로 wiring 래퍼(옵션 B)로 구현했다. `chat_outcome`을 `ChatUseCase` 래퍼로 옮길지는 **[미확정]**이며, 스키마가 같으므로 소비자에게 영향이 없다.
- 설계의 `route_kind`(RAG/STRUCTURED/REPLAY)는 `chat_outcome`(`STRUCTURED`, `REPLAYED`)으로 현재 구분되므로 이번에는 쓰지 않는다(추가만 허용이라 이후 추가 가능).

---

# 5. 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| Langfuse(ADR-019) | 보류: 오버헤드, 신규 의존성, 외부 전송 승인, Sentry 설정 변경 (ADR-019 §11) |
| 기존 `request completed` 레코드 확장 | 기존 NFR-O02 레코드 스키마 불변 유지, 플래그로 독립 제어 불가. 대가: 로그량 증가(chat 요청당 1줄) |
| 인라인 `with timed(...)`로 `pipeline.py`/`chat.py` 수정 | 동결 대조군 파일 수정(다음 단계의 결정 사항, 설계 §5) |
| Prometheus/OpenTelemetry 지표 | 신규 의존성·새 노출 endpoint 필요. 이번 목표에 비해 과함 |

---

# 6. 검증 기록

- 시험: `tests_app/test_latency.py` 55개 + `test_module_boundaries.py`의 신규 모듈 7개 검사. 전체 `tests_app` 실행에서 새 실패 0, 기존 테스트 제거 0.
- 시험이 고정하는 것: 요청당 레코드 1건, `request_id`·`X-Request-ID`·`request completed` 일치, `e2e_ms == duration_ms`, 성공/재생/구조화/거부/공급자 실패/처리되지 않은 예외, 동시 60 요청의 교차 오염 없음, 개인정보 canary(질문·답변·owner·문서 제목·본문·키·오류 메시지·conversation/turn id) 미노출과 검출기 비공허성, 장애 격리, 기본 꺼짐 동일성(켠 경우와 `dask.latency` 외 로그 형태 동일), 로거 독립, Sentry 불변(성공 요청 전송 항목 0, 실패 요청의 이벤트 형태가 플래그와 무관하고 `chat latency` 텍스트가 전송 바이트에 없음), 요청 취소.
- 뮤테이션 확인: 플래그 무시, 값 무검증 기록, 허용 목록 우회, 예외 격리 제거, 두 번째 시계 읽기 — 각각 시험이 실패함을 확인한 뒤 원복했다.
- 집계 도구 시험: `tests_app/test_latency_report.py` 58개. 알려진 값의 정확한 mean/p50/p95/max, nearest-rank가 저장소 기존 구현과 같음, n=19/20 경계, 단계 누락은 표본 제외(0 아님), 다른 로그 무시, 무효 레코드 24종(잘린 JSON·누락·형 오류·범위·음수·NaN/Infinity·알 수 없는 outcome·미허용 필드)의 제외·계수·종료 코드, 혼합 로그, 중복 `request_id`, `--expected-count` 일치/부족/초과·무효 제외·중복과의 조합, 기대 건수 없을 때 유실 미검증 표시, HTTP/outcome 집계와 모집단 분리, 출력에 `request_id`·원본 줄·비밀 값이 없음, 유효한 JSON(NaN 없음), 여러 입력·stdin·깨진 바이트·읽기 실패·잘못된 인자, 서버 허용 목록과의 일치, 그리고 **실제 앱이 쓴 로그 스트림**(51건 + 다른 로그 다수)을 무효 0건으로 읽고 `--expected-count`가 일치함.
- 집계 도구 뮤테이션 확인(11종): 누락 단계를 0으로 계산, NaN/Infinity 허용, 음수 허용, 버림 인덱스 백분위, n<20에서 p95 보고, 중복 무시, 기대 건수를 무효 포함 건수와 비교, logger 필터 제거, 중복 상세에 `request_id` 출력, 무효 레코드를 통계에 포함, 잘린 레코드를 잡음으로 취급 — 각각 시험이 실패함을 확인한 뒤 원복했다.
- 단계 시간 시험(20개)이 고정하는 것: 첫 질문은 retrieval·sufficiency·generation만, 후속 질문은 contextualize_ms가 추가됨, 가짜 시계에서 contextualize 250.0 / generation 500.0이 서로 섞이지 않음(중복 집계 없음), 근거 부족은 generation_ms 없음, 구조화·재생·거부는 단계 없음, 공급자 실패(생성·맥락화)에서 실행된 단계만 남음, 동시 60 요청의 단계 교차 오염 없음, 단계 합 ≤ e2e, 꺼짐이면 파이프라인이 스택의 실제 객체를 그대로 받음, 켜져도 `stack.*` 필드는 실제 클래스이고 결과가 동일, 시계·기록 객체 실패 시 응답 동일.
- 단계 시간 뮤테이션 확인: 맥락화 미계측, 두 단계가 한 키 공유, 생성을 `GenerationService.generate`에서 계측, `timed`가 예외를 삼킴, 플래그 무시, 알 수 없는 단계 키 허용, 허용 목록에서 단계 필드 제외 — 각각 시험이 실패함을 확인한 뒤 원복했다.
- **오버헤드 A/B (M10-L4)**: 같은 빌드에서 플래그만 바꾼 인프로세스 ASGI 측정. 결정적 Fake 임베딩·LLM, 동시성 1·4·16·32, 프로파일 2종(`cpu`, `sleep`), 셀당 6블록 교차 배치(OFF-A·OFF-B·ON, A/A 잡음 바닥), 실행마다 새 프로세스, 총 192회. 설계와 합격 기준은 결과 확인 전에 [설계 문서](../proposals/m10-latency-overhead-ab-design.md)로 확정했다. **[검증-실측, 제한 조건 아래]**
  - 사전 등록 기준 판정 **PASS**: 응답·오류율 회귀 없음(오류율 0, 모든 arm 응답 해시 동일), ON 72회 모두 `latency_report.py --expected-count`로 누락·중복·무효 0건, OFF 120회 모두 latency 레코드 0건, 요청별 `e2e_ms == duration_ms`.
  - 가장 깨끗한 추정(`cpu`, 동시성 1; 잡음 바닥 0.003 ms): 요청당 p50 **+0.039 ms**, p95 +0.040 ms, CPU +0.038 ms. 이 요청은 0.9 ms로 매우 짧은 최악 조건이라 +4.3%는 상대 비용의 상한이다. `sleep` 프로파일 동시성 1·4는 잡음 바닥이 측정값과 같은 크기라 분해되지 않는다. 포화 셀(동시성 16·32)은 판정하지 않았고 `sleep`에서 처리량이 약 −2.4…−2.8%, `sleep-c32` p95의 변화는 분해되지 않았다. 자세한 수치와 한계는 [결과 문서](../proposals/m10-latency-overhead-ab-results.md).
  - 서버 `e2e_ms`는 자신의 출력 비용을 포함하지 않는다(`duration_ms` 계산 뒤에 쓴다). 계측 비용은 클라이언트 관측 E2E로 재야 한다.
- **journald 경유 검증 (M10-L5)** **[검증-실측, 제한 조건 아래]**: 실제 HTTP·uvicorn·`systemd-run --user` → journald, 결정적 Fake, 8회(ON/OFF 각 4), 실행당 chat 1638건. 사전 등록 기준으로 판정 **INCONCLUSIVE**. 완전성 J1(누락·중복·무효 0, `--expected-count` 종료 코드 0, `request completed`와의 교차 검증 포함)·조인 J2·부재 J3·비밀 J4·수집 형식 J5·오류율 E1·운영 불변 E2는 **PASS**. 클라이언트 E2E는 c=1 Δp50 +0.337 ms(상대 +2.3%), Δp95 +0.326 ms이고 L2 상대 기준(5%/10%, c=1·4)은 PASS, **L1 p50 절대 기준(0.30 ms)은 OFF끼리의 잡음 바닥 0.59 ms 때문에 INCONCLUSIVE**, D(손실 탐지)는 부하가 한도 아래였고 폐기 실험을 하지 않아 **NOT_VERIFIED**. 측정 요청당 로그 줄은 OFF 8.0 → ON 9.2(+16%), 줄당 journald export 약 1417 B. 속도 제한 그룹은 사용자 단위가 `user@1000.service`라 운영 `dask.service`와 다르다. 이 실행에서 저널의 가장 오래된 보관 파일 1개(kernel/journald 드라이버 메시지, `dask` 항목 0)가 삭제되었다. 자세한 수치와 한계는 [결과 문서](../proposals/m10-journald-validation-results.md).
- **측정하지 않은 것**: 실제 provider·GPU 임베딩이 있는 요청의 비율 오버헤드, **journald 속도 제한으로 로그가 실제로 폐기될 때의 동작과 손실 탐지(D)**(L5의 부하는 한도 아래였다; 로컬 파일 sink와 L5 모두 손실 0건), 개방 루프(고정 도착률) 지연, 실사용자 환경 성능, `INSUFFICIENT_EVIDENCE`·`STRUCTURED`·5xx·취소 경로. 설계의 +0.08 ms(옵션 M) 같은 프로토타입 값은 **[설계-실측]**이며 이 구현의 값이 아니다.

---

# 7. 로드맵 (이 ADR의 결정 범위 밖, 승인 후)

| 단계 | 내용 | 상태 |
|---|---|---|
| L-0 | 범위 승인(AGENTS.md 현재 작업 밖 운영 관측성) | 사용자 승인 |
| L-1/L-2 | 모듈 + 플래그 + 미들웨어 E2E 레코드 | 구현·시험 완료, PR #74로 병합 |
| L-3 일부 | 단계 시간 4종: `retrieval_ms`, `sufficiency_ms`, `generation_ms`, `contextualize_ms` (§3.7) | 구현·시험 완료, PR #75로 병합 |
| L-3/L-4 나머지 | `structured_ms`, `llm_called`, `failed_stage`, `route_kind` | 미구현 |
| L-5 | `scripts/latency_report.py`(nearest-rank p50/p95, 모집단 분리, `--expected-count` 유실 검증, 중복 검출) (§3.8) | 구현·시험 완료, PR #76으로 병합. `request completed`와의 교차 검증, `e2e_ms`↔`duration_ms` 조인은 도구에는 미구현(A/B 하네스가 실행마다 따로 확인) |
| L-4/L-6 | 구현 코드로 A/B 재측정(하네스 `scripts/latency_overhead_ab.py`, 결과 문서) | 실행·시험 완료(미커밋), 판정 PASS(제한 조건, §6) |
| L-7 | journald 경유 부하 시험(스테이징, `--expected-count`), 배포 문서 갱신 | 실행·문서 완료(미커밋), 판정 INCONCLUSIVE(M10-L5, §6). 남은 것: 손실 시 탐지(D)의 실측(격리된 journald), 운영 단위 속도 제한 그룹 확인 |

---

# 8. 승인 항목

상태 (2026-10-22): L-0만 승인되었다. 나머지는 **Open**. 아래 각 항목의 **L5 권고**는 M10-L5 결과에 따른 제안이며 결정이 아니다.

- **R-1** 이 ADR의 Draft→Proposed→Accepted 전환과 System-Architecture §42 범위 한정 주석. **L5 근거와 권고**: journald 경유 완전성·조인·비밀·수집 형식(J1–J5)과 운영 비간섭(E2)은 PASS였으나 **전체 판정은 INCONCLUSIVE**이다(L1 p50 잡음 바닥 초과, D 미검증). 따라서 Accepted로의 전환은 "기본 꺼짐, 선택적 켬"으로 범위를 한정하고 이 두 미검증 항목과 아래 R-5의 보존 위험, §6의 사용자 단위 한계를 **승인 조건에 명시하는 경우에만** 근거가 있다. 그렇지 않으면 Proposed를 유지한다.
- **R-2** 오버헤드 합격 기준(설계 D-g): A/B 설계 문서가 결과 확인 전에 기준을 정했다(G3a 동시성 1 p50 ≤ 0.30 ms·p95 ≤ 0.50 ms, G3b 요청당 CPU ≤ 0.30 ms, G3c `sleep` 동시성 1·4 p50 ≤ 5%·p95 ≤ 10%, 잡음 바닥이 기준보다 크면 INCONCLUSIVE). A/B(L-4) 실행 결과는 PASS, 실제 경로(M10-L5)는 INCONCLUSIVE. **기준 수치의 채택 승인은 Open.** **L5 근거와 권고**: 상대 기준(5%/10%)은 실제 HTTP·journald에서도 판정 가능했으나(c=1·4 PASS, 단 p50의 잡음 바닥 4.0–4.6%가 기준 5%에 가까워 여유가 얇다) 절대 기준 0.30 ms는 잡음 바닥 0.59 ms로 분해되지 않았다(L1 p50 INCONCLUSIVE, L1 p95는 PASS이나 잡음과 구분 불가). 기준을 사후 변경하지 않으며, 절대 기준은 인프로세스 시험에서만 판정에 쓰고 실제 경로 시험은 상대 기준과 더 많은 반복을 쓰는 것을 권고.
- **R-3** 기본값을 켜짐으로 바꿀지(설계 D-c): A/B 뒤 결정. 현재는 꺼짐(코드 기본값 `latency_log_enabled=False`, `deploy/dask.env.example`에 주석 처리, M10-L5에서 `src/`·기본값 변경 없음). **L5 권고**: 꺼짐 유지. 켜면 측정 요청당 로그 +16%이고, 켜는 일은 재시작이라 메모리 저장소의 대화가 지워진다.
- **R-4** 단계 계측 구현 방식: 단계 시간은 wiring 래퍼(옵션 B)로 구현했다(§3.7); 승인 대기. §4의 라우터 한 줄을 래퍼로 옮길지는 미정.
- **R-8** `generation_ms`/`contextualize_ms`를 제공자 호출로 한정한 경계(§3.7)가 설계 §4.3(스테이지 경계)과 다르다는 점의 승인.
- **R-5** 부하 시험 환경(설계 D-h)과 journald 한도 조정 여부. 한도 변경은 서버 설정 변경이라 별도 승인. 오버헤드는 가짜 provider로 얻었고(L-4), journald 경유 시험은 L5에서 한도 아래 부하로 했다. **L5 권고**: 이 호스트의 journald는 약 4 GiB 한도에 차 있고 사용량의 57%(2304 MiB)가 10월 14일 사고의 비정상 종료 파일(`.journal~` 84개)이다. 부하 시험은 오래된 로그를 삭제하므로 격리된 journald에서 하고, 한도 조정·정리는 운영자가 별도로 판단(이 작업에서는 하지 않았다). 운영의 공개 요청 제한(분당 60회)이면 로그는 대략 초당 10줄 이하라 기본 속도 제한(333줄/s)의 3% 아래로 **추정**되나 실측은 아니다.
- **R-6** `deploy/dask.env.example`·`deploy/README.md`에 `DASK_LATENCY_LOG_ENABLED`와 집계 사용법 문서화: 집계 슬라이스에서 작성했다("Chat latency records"). M10-L5에서 journald 경유 검증의 확인된 것·확인하지 못한 것, 로그량, 보존 위험, 비용, 재시작 제약을 같은 절에 추가했다(`deploy/dask.env.example`은 변경 없음, 기본값 꺼짐). 배포 문서 갱신은 승인 대기.
- **R-7** 운영(production) 활성화: 별도 승인. **L5 권고**: 판정이 INCONCLUSIVE라 기본값 변경이나 상시 활성화는 권고하지 않는다. D 실측, 운영 단위 속도 제한 그룹 확인, 로그 보존(한도·`.journal~`) 결정, 재시작 시점 결정 뒤 **시간 제한 활성화(예: 1주)** 를 `--expected-count` 검증과 함께 하는 것을 권고. `conversation_id` 로그 노출은 [별도 이슈](../proposals/m10-issue-conversation-id-in-logs.md).

---

# 9. 위험과 롤백

| 위험 | 평가 | 완화 |
|---|---|---|
| journald 속도 제한(기본 `RateLimitBurst=10000`/30s, 서비스별)으로 부하 시험 중 레코드 조용한 유실 | 설계 §3.4, §9.4: 약 66 req/s 초과 시 현실적(L5에서 측정 요청당 줄 수가 OFF 8.0 / ON 9.2로 확인되어, 대화 생성·uvicorn 줄을 포함한 실제 경계는 이보다 낮다). L5는 한도 아래 부하만 시험했다. 집계 도구(§3.8)는 `--expected-count`가 있을 때만 유실을 확인하고, 그 한계가 있다 | 부하 시험은 반드시 `--expected-count`로 검증한다. 없으면 유실을 검증하지 않은 것이다. `dask.latency`만 INFO로 두면 한도가 올라간다(§3.4) |
| `ContextVar` 전파가 Starlette/anyio 버전에 의존 | 현재 스택에서 동시 60 요청 시험으로 고정. 깨지면 `chat_outcome`만 비고 요청은 정상 | 시험 유지, 필드 누락률 모니터 |
| 스키마가 사실상 계약이 됨 | 집계 도구가 의존하게 될 것 | 추가만 허용, 스키마 시험 |
| 로그량 증가 | chat 요청당 1줄(약 +25%; L5 측정으로는 측정 요청당 OFF 8.0 → ON 9.2줄, +16%, 줄당 journald export 약 1417 B) | 플래그, 로거 수준 분리 |
| **journald 보존 위험** (L5 관측) | 이 호스트의 journald는 기본 한도(약 4 GiB)에 차 있고 사용량의 57%(2304 MiB)가 비정상 종료 파일(`.journal~` 84개)이다. 새로 쓰는 로그는 가장 오래된 보관 파일(128 MiB 단위)을 삭제한다. L5 8회(약 122 MiB 기록) 동안 파일 1개(kernel/journald 드라이버 메시지, `dask` 항목 0)가 삭제되었다. 켜면 로그가 늘어 삭제가 빨라진다 | 한도 조정·정리는 운영자의 별도 결정(이 ADR이 하지 않는다). 부하 시험은 격리된 journald에서 한다. 활성화 전후에 가장 오래된 `dask` 항목 시각을 기록한다 |
| **사용자 단위 검증의 한계** (L5) | 검증은 `systemd-run --user` 단위(`_SYSTEMD_UNIT=user@1000.service`)에서 했다. 속도 제한 그룹·저장 파일(`user-1000.journal`)이 운영 `dask.service`와 다르다. Fake provider, 닫힌 루프, 반복 4회, 운영과 같은 호스트의 다른 프로세스. 부하는 모두 한도 아래이고 폐기 실험은 하지 않았다(D 미검증) | 운영 단위에서의 속도 제한 그룹과 `LogRateLimit*` 동작은 미확인으로 남긴다. 활성화 때는 `--expected-count`로 구간별 검증한다 |

롤백: `DASK_LATENCY_LOG_ENABLED`를 끄고 재시작(**재시작은 메모리 저장소의 대화를 지운다** — 기존 운영 제약). 코드 롤백은 변경이 작아 revert로 충분하다.
