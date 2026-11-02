# ADR-021 — LLM Token Usage Collection (M11-2)

# 1. Status

```
Decision status: Proposed (2026-10-26). 승인 전에는 Accepted로 바꾸지 않는다.
Implementation status: 수집(어댑터 → ContextVar 슬롯 → 용도별 래퍼 → UsageSink)과 로그 sink가 구현되어 `main`에 병합되었다(PR #81). 이후 M11-4(ADR-023)가 호출 바인딩과 응답 검증 필드를 호환 가산 방식으로 더했다.
Production activation: 허가되지 않았다. 기본값은 꺼짐(DASK_USAGE_LOG_ENABLED=false)이다.
```

- 범위: **OpenAI Responses API 응답의 토큰 사용량을 호출 단위로 수집해 `UsageSink`에 넘기는 방법과, 절대 남기지 않는 것.**
- 범위 밖(이번 단계에서 구현하지 않음): PostgreSQL 사용량 저장·마이그레이션, 모델별 단가, 비용 계산, BudgetGuard·월간 차단, `turn_id`/`conversation_id` 연결, `cache_write_tokens`·`output_tokens_details`(reasoning) 수집, 스트리밍.
- 관계: ADR-019 §L-5(어댑터가 `usage`를 방어적으로 읽어 `ContextVar`로 전달)의 설계를 이어받는다. ADR-019는 Deferred이고 Langfuse는 도입하지 않는다. ADR-020(지연 계측)의 래퍼·플래그·허용 목록 규약을 따른다.

표기: **[검증-시험]** 이 저장소의 시험으로 확인 · **[검증-실측]** 설치된 `openai 2.54.0`에서 확인 · **[미검증]** · **[제안]**

---

# 2. Context

- `LLMPort.generate(prompt) -> str`(§18)에는 토큰 수를 실을 자리가 없고, 바꾸지 않는다. 어댑터는 이전까지 `response.usage`를 버렸다.
- 같은 `LLMPort` 인스턴스가 두 용도로 호출된다: 답변 생성(`GenerationService`)과 후속 질문 맥락화(`QueryContextualizer`). 요청 하나에 호출이 최대 2번이다. 근거 부족이면 호출이 없다.
- `Response.usage`는 `Optional`이다 **[검증-실측]**. 필드: `input_tokens`, `output_tokens`, `input_tokens_details.cached_tokens` **[검증-시험]**(설치된 SDK의 모델로 확인). `InputTokensDetails.cache_write_tokens`는 최신 SDK에서 필수 필드지만 `>=2.9` 하한의 SDK에는 없을 수 있다. 우리는 읽지 않는다.
- 응답이 도착한 뒤 잘림(`max_output_tokens`)·content filter·refusal로 실패한 호출도 토큰은 과금된다.

---

# 3. Decision

## 3.1 수집 경로

```
UsageRecordingLLM(purpose)             ← 용도별 래퍼, LLMPort 구조를 만족
  with capture_usage():                ← 호출 직전 요청별 슬롯을 ContextVar에 연다
      inner.generate(prompt)           ← OpenAIResponsesLLM
          응답 수신 직후, 텍스트 추출보다 먼저:
          report_usage(extract_usage(response))
  finally: sink.record(UsageRecord)    ← 성공·실패 모두, 슬롯을 닫은 뒤
```

- `dask/usage.py`(표준 라이브러리만)가 타입·슬롯·래퍼·로그 sink를 가진다. `infrastructure/llm/openai_usage.py`의 `extract_usage`가 provider 응답 모양을 아는 유일한 곳이다.
- 어댑터는 자기 상태에 사용량을 두지 않는다(공유 어댑터의 속성은 모든 동시 요청이 공유한다). 슬롯이 없으면 `report_usage`는 아무것도 하지 않는다(벤치마크·평가 스크립트 불변).
- 용도(`GENERATION`/`CONTEXTUALIZE`)는 래퍼가 정한다. 래퍼는 `_pipeline_stages`에서 단계마다 하나씩 씌우며, 지연 래퍼(`timed_stage`)와 함께 켜져도 사용량 래퍼가 바깥이라 `*_ms`는 provider 호출만 잰다.
- `LLMPort`, `GenerationService`, `dask.ai`, `dask.application`은 수정하지 않았다.

## 3.2 모르는 것은 0이 아니다

호출의 사용량 상태는 세 가지이며 합치지 않는다.

| `usage_status` | 뜻 | 토큰 필드 |
|---|---|---|
| `REPORTED` | 응답을 받았고 유효한 수치가 있다 | `input_tokens`, `output_tokens`, (`cached_tokens`) |
| `UNAVAILABLE` | 응답을 받았지만 수치가 없거나 쓸 수 없다 | 없음 |
| `NO_RESPONSE` | 응답을 관찰하지 못했다(응답 전 실패, 또는 어댑터가 보고하지 않음) | 없음 |

- 호출 결과는 `outcome`(`SUCCEEDED`/`FAILED`)으로 따로 쓴다. 따라서 "응답을 받았지만 usage가 없는 성공"과 "…없는 실패"가 구분된다.
- 토큰 필드는 `REPORTED`일 때만 존재하고, 아니면 **생략**한다(0도 null도 아니다). `UsageRecord`는 상태와 수치가 어긋난 조합을 만들 수 없다.
- 유효성: `int`이고 `bool`이 아니며 0 이상. `input_tokens`·`output_tokens` 중 하나라도 무효면 둘 다 쓰지 않는다. `cached_tokens`는 따로 판단하며 무효이거나 `input_tokens`보다 크면 그 필드만 생략한다.
- **이후 비용·예산 계산은 `UNAVAILABLE`/`NO_RESPONSE`를 "지출 불명"으로 다뤄야 하며 무료로 취급하면 안 된다.** `NO_RESPONSE`에는 timeout처럼 과금 여부를 알 수 없는 호출이 포함된다.

## 3.3 로그와 원장의 분리

- `LoggingUsageSink`(`dask.usage` 로거, 메시지 `llm token usage`)는 **관측용**이다. journald는 속도 제한·vacuum으로 레코드를 잃을 수 있고, 유실을 세지 않는다. **월간 비용 차단의 근거로 쓰지 않는다.**
- 원장은 `UsageSink` 프로토콜(`record(UsageRecord)`)을 구현하는 별도 sink의 몫이다. `build_stack(usage_sink=…)`가 그 자리다. 이번 단계에는 구현이 없다. **[2026-10-27, M11-3]** 그 sink는 ADR-022(Proposed)가 정의하고 개발 저장소에 구현했다(`PostgresUsageLedgerSink`, 기본 꺼짐). 이 ADR의 결정은 바뀌지 않았다.
- `UsageRecord.call_id`(호출마다 고유)는 후속 원장이 멱등하게 쓰기 위한 키다. sink는 요청 컨텍스트 안에서 동기 호출되므로 `dask.log.current_request_id()`를 읽을 수 있다.
- 현재 래퍼는 sink 실패를 삼킨다(계측이 요청 결과를 바꾸지 않는다). **원장 sink의 쓰기 실패를 fail-open으로 둘지 fail-closed로 둘지는 BudgetGuard 설계에서 결정한다.** 이 ADR은 그 결정을 하지 않는다.

## 3.4 로그 레코드

```json
{"message": "llm token usage", "logger": "dask.usage", "request_id": "…", "call_id": "…",
 "purpose": "GENERATION", "model": "…", "outcome": "SUCCEEDED", "usage_status": "REPORTED",
 "input_tokens": 812, "output_tokens": 96, "cached_tokens": 512}
```

- 허용 목록 `_FIELDS`로만 만든다(추가만 허용). 값은 정수, 고정 단어, 설정의 모델 이름(형식 검사 통과 시), 무작위 호출 ID뿐이다.
- 쓰지 않는 것: 질문, 프롬프트, 답변, 문서, 예외 클래스·메시지, `conversation_id`, `turn_id`, API 키, provider 응답의 `model`·`id`. `turn_id` 연결은 이번 범위가 아니다.
- `dask.usage` 로거는 켜지면 `log_level`과 무관하게 INFO로 고정하고, 꺼지면 상속으로 돌린다(`dask.latency`와 같다). 필드를 담으려면 `DASK_LOG_FORMAT=json`이어야 한다.

## 3.5 설정

- `Settings.usage_log_enabled`(`DASK_USAGE_LOG_ENABLED`, `true/false/1/0`, 그 밖은 기동 거부). **기본 꺼짐.** `latency_log_enabled`와 독립이다.
- 꺼짐: 래퍼를 설치하지 않는다. 파이프라인은 이전과 같은 객체를 받는다 **[검증-시험]**.

## 3.6 장애 격리

`capture_usage`, `report_usage`, `extract_usage`, `UsageRecordingLLM`의 기록 단계, `LoggingUsageSink`는 `Exception`을 삼키고 업무 로직이 분기하는 값을 돌려주지 않는다. provider의 반환값과 예외 객체는 그대로 통과한다 **[검증-시험]**. 슬롯 설치가 실패하면 추정하지 않고 그 호출을 기록하지 않는다.

---

# 4. 알려진 한계와 미해결

- **[미검증]** `uv.lock`이 고정한 `openai` 버전이 아니라 설치된 2.54.0에서만 필드를 확인했다. `test_the_sdk_still_names_the_fields_we_read`가 SDK가 필드 이름을 바꾸면 실패한다.
- 응답 전에 끊긴 호출(`NO_RESPONSE`)의 과금 여부는 알 수 없다. 수집으로 해결되지 않는다.
- `NO_RESPONSE`/`SUCCEEDED`는 보고하지 않는 provider(가짜 LLM 포함)에서도 나온다. 현재 어댑터는 하나뿐이다.
- 호출 단위 기록이며 요청·대화·턴 단위 합산은 하지 않는다.
- 로그 유실을 검증하는 도구는 없다(`latency_report.py`에 해당하는 것이 없다).

# 5. 후속 결정(이 ADR이 하지 않는 것)

- 사용량 원장 스키마·마이그레이션과 `UsageSink` 구현, 단가표·비용 계산, BudgetGuard와 실패 시 정책, `turn_id` 연결, 운영 활성화 승인.

# 6. 변경 파일

`src/dask/usage.py`(신규), `src/dask/infrastructure/llm/openai_usage.py`(신규), `openai_responses.py`(응답 수신 직후 `report_usage(extract_usage(response))` 한 줄), `composition_root/wiring.py`, `composition_root/config.py`, `log.py`, `api/app.py`, `tests_app/test_token_usage.py`(신규), `deploy/`(문서).
