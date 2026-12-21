# ADR-024 — LLM Provider / Model 선정

# 1. Status

```
Proposed (골격만 작성됨)
```

- 작성일: 2026-12-21
- 번호: ADR-023이 마지막 사용 번호. ADR-015는 ADR-014 동반 문서로 예약됨.
- 출처: `m2-service-baseline.md` §2.5가 "LLM Provider ADR 미작성, provider/model을 고르지 않는다"로 남긴 Open Decision. `System-Architecture.md` §42, `NFR.md` §15.
- Accepted 조건: §6 비교표가 §3 driver 기준으로 채워지고, §7의 검증 중 최소한 G-eval 항목이 실측 evidence로 존재할 것.
- **이 문서는 골격이다.** `[작성]`으로 표시된 칸은 하원이 채운다. 아래에 미리 적은 내용은 저장소에서 확인한 사실뿐이며 후보 평가나 추천이 아니다.

---

# 2. Context

## 2.1 현재 저장소의 사실 (결정이 아니라 관측)

```
LLMPort.generate(prompt) -> str          §18 계약. 유일한 generation 경계
OpenAIResponsesLLM                       구현된 유일한 adapter
generation_model 기본값                   없음 (미설정 = 미결정, factory가 거부)
기록상 사용된 모델                         gpt-5.4-nano (M2 smoke, ADR-014 e2e),
                                         gpt-5.4-mini (M7-6 30문항×3회, ADR-023 프로브 계획)
```

- 위 모델은 **사용 기록이지 채택이 아니다** (m2-service-baseline §2.5.4).
- 이미 존재하는 인프라: 토큰 사용량 수집(ADR-021), 원장·비용(ADR-022), 월 예산 가드(ADR-023, 월 5,000원, 운영 미활성). 이들은 **OpenAI Responses API 응답 모양을 전제로 한다.** provider를 바꾸면 영향 범위가 어디까지인지가 §5 질문 중 하나다.
- M5 generation baseline runner(`scripts/generation_baseline_runner.py`)가 있다. 유료 호출이며 `--provider openai --model <id>`를 요구한다.
- 알려진 생성 단계 실패: 학기 불일치 근거를 단정(ADR-014 Addendum A §15.1). 모델은 대체로 "근거에 없다"고 정직하게 답했다(ADR-014 line 44, 11질문×3회 e2e).

## 2.2 이 ADR이 소유하지 않는 것

- Embedding Model (ADR-001), Search Store (ADR-003), Parser/Chunking (ADR-002)
- Evidence Sufficiency 알고리즘과 evidence selection (ADR-014)
- 예산 정책 값과 가드 동작 (ADR-023)
- Phase 3 서비스 분리 / Local LLM serving 자체 (별도 ADR, trigger 발생 시)
- **평가 지표 정의와 Judge 신뢰성 검증 방법** (F-012 / Evaluation Plan — 아래 §5 Q2 참고)

## 2.3 두 개의 결정을 구분해야 한다

```
(a) Generation provider/model — 사용자 답변을 만드는 모델
(b) Judge provider/model     — Faithfulness/Groundedness를 채점하는 모델
```

(a)와 (b)가 같은 모델이면 self-preference 편향 가능성이 있다. 이 ADR이 (a)만 소유하는지 (b)까지 소유하는지는 §5 Q2에서 정한다.

---

# 3. Decision Drivers

```
D1. 한국어 학교 문서 grounded 답변 품질 (근거 밖 단정 빈도, 근거 부족 시 거절)
D2. 비용 — 월 5,000원 예산(ADR-023) 안에서 감당 가능한가
D3. 재현성 — 날짜 스냅샷 고정 가능 여부 (ADR-023 P-22, NFR-RE01)
D4. 사용량 메타데이터 — 토큰/캐시 토큰 보고 (ADR-021~022 전제)
D5. 교체 비용 — LLMPort 뒤에서 adapter만 바꾸면 되는가, 가드/원장 수정이 따라오는가
D6. 운영 복잡도 — 혼자 운영, API 키/지출 한도/장애 대응
D7. 로컬 실행 가능성 — Phase 3 migration 경로 (ADR-001 §9 T8: GPU co-location 미검증)
D8. 데이터 취급 — 공개 학교 문서만 외부 전송 (Phase 1 범위), 사용자 대화 내용의 외부 전송 허용 범위 [작성]
```

→ 우선순위 / 가중치: **[작성]** (D2와 D1이 충돌할 때 무엇을 앞세우는가)

---

# 4. Hard Constraints

```
[ ] 월 비용 상한: 5,000원 (ADR-023 범위에 명시된 월간 예산) — 후보별 월 추정치가 이 안에 들어오는가 [작성]
[ ] LLMPort 계약 불변 (generate(prompt) -> str)
[ ] 날짜 스냅샷 지원 필수 여부 [작성]
[ ] 사용량(토큰) 보고 필수 여부 — 없으면 ADR-023 가드가 "지출 불명"으로 처리됨 [작성]
[ ] 외부 전송 허용 데이터 범위 [작성]
```

---

# 5. 핵심 질문

```
Q1. Phase 1 generation에 hosted API를 계속 쓰는가, 아니면 후보에 local 모델을 올리는가?
    (local을 올리려면 ADR-001 §9 T8 검증이 선행되어야 한다.)
Q2. Judge는 generation과 다른 provider/모델이어야 하는가? 이 ADR이 (b)를 소유하는가?
Q3. OpenAI 외 provider를 후보에 올리면 ADR-021~023(수집·원장·가드)을 얼마나 다시 쓰는가?
    그 비용을 감수할 만큼 D1 격차가 실측으로 보이는가?
Q4. 모델 크기 등급(nano/mini/그 위)을 고정하는 결정과 provider를 고정하는 결정을 분리할 것인가?
```

---

# 6. Considered Options

후보 shortlist: **[작성]** — 조사 후 하원이 확정. 아래는 칸 구조만 제안한다.

```
O1. 현재 사용 기록이 있는 hosted API 모델군 (모델 id 확정 필요)
O2. 다른 hosted API provider 1~2개 (shortlist 필요)
O3. Local / open-weight 모델 (Phase 3 선행 검증 조건부)
O4. 이중 구성: 생성은 소형, 특정 용도(contextualize 등)는 별도 모델 (ADR-021의 용도 구분 활용)
```

| Option | D1 품질 | D2 비용 | D3 스냅샷 | D4 usage 보고 | D5 교체 비용 | D6 운영 | D7 local 경로 | D8 데이터 |
|---|---|---|---|---|---|---|---|---|
| O1 | | | | | | | | |
| O2 | | | | | | | | |
| O3 | | | | | | | | |
| O4 | | | | | | | | |

→ 각 칸은 **출처가 있는 사실 / 실측 / 추정**을 구분해서 쓴다 (ADR-021의 `[검증-시험]` `[검증-실측]` `[검증-문서]` `[미검증]` 표기 재사용). 가격·모델 id는 조회일을 같이 적는다.

---

# 7. 검증 계획 (PoC / Benchmark)

선행: generation 평가 방법이 정해져야 후보 간 품질 비교가 의미를 가진다.

```
G-eval  동일 Golden v1 질문 집합, 동일 retrieval/evidence(고정), 모델만 교체
        측정: 근거 밖 단정, 근거 부족 시 거절 정확도, 인용 정확도 (지표 정의 = F-012 owner)
G-cost  실제 토큰 사용량 기반 월 비용 추정 vs 5,000원
G-repro 같은 입력 반복 실행 변동 (temperature/seed 지원 여부)
G-swap  adapter 교체 시 수정되는 파일 목록 (D5 근거)
```

- small-n 주의: Golden v1은 15문항(answerable 일부). 차이가 작으면 후보 탈락의 독립 근거로 쓰지 않는다 (retrieval-benchmark-plan의 slice 원칙과 동일).
- 유료 호출은 `generation_baseline_runner`의 opt-in 규칙을 따른다. 기록 형식은 run-manifest-spec 확장 필요 여부 [작성].

---

# 8. Decision

**[작성]** — 입력: §6 표, §7 실측. 여기서 결정되는 것과 결정되지 않는 것을 구분해 적는다.

# 9. Consequences / Revisit Triggers

**[작성]** — 예시 trigger: 가격/모델 deprecation, 월 예산 초과, Phase 3 local serving trigger 발생, Judge 신뢰성 검증 실패.

# 10. 열린 항목

```
- ADR-001 §9 T8 (LLM + embedding GPU co-location) 미검증
- F-012 평가 지표 / Judge / 목표 수치 미정 (Evaluation Plan)
- ADR-023 운영 활성화 전 (G-1 프로브) — 운영 모델명 확정은 그 이후 (P-22)
```
