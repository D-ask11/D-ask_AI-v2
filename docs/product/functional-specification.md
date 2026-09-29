# D-ask v2 기능 명세서

## 1. 문서 목적

본 문서는 D-ask v2 Phase 1에서 제공해야 하는 기능과 각 기능의 관측 가능한 동작 요구사항을 정의한다.

본 문서에서는 기능의 **동작**, **Acceptance Criteria**, **Open Decision**을 분리한다.

- 기능 동작: 시스템이 제공해야 하는 행동
- Acceptance Criteria: 구현 완료 여부를 Yes/No로 판정할 수 있는 기준
- 품질 지표 및 목표값: Evaluation Plan에서 정의
- 구현 전략이 미결정인 사항: Open Decision으로 명시하고 Technical Design / ADR에서 결정

프레임워크, 데이터베이스, 통신 프로토콜, Retrieval 구현 세부 전략 등의 기술 선택은 시스템 아키텍처 및 ADR에서 별도로 결정한다.

---

# 2. Phase 1 Scope

## 2.1 목표

Phase 1은 학생 대상 배포 MVP가 아니라, 개발자 본인 및 소수 테스트 사용자를 대상으로 **측정 가능한 학교 문서 RAG baseline**을 구축하고 검증하는 단계다.

## 2.2 포함 범위

- Conversation 생성 및 관리
- Message 입력 및 AI 응답
- 연속 대화 Context
- 공개 학교 문서 반입
- 문서 처리 및 Indexing
- Baseline Dense Retrieval
- Evidence Sufficiency 판정
- Grounded Answer 생성
- Citation 제공
- 근거 부족 처리
- Golden Dataset 구축
- Retrieval Evaluation
- Generation Evaluation

## 2.3 제외 범위

- 사용자 임의 파일 첨부 Q&A
- 실제 로그인 / OAuth / JWT 기반 Authentication
- Hybrid Search / BM25 / RRF
- Reranker
- 독립 질문 대상 Query Rewrite / Query Expansion / HyDE (후속 질문의 대화 의존 해석은 F-003 범위로 Phase 1에 포함된다 — PRD §5.1)
- Local LLM Serving
- GraphRAG
- Agent / Tool Calling
- MCP / External Service Integration
- Long-term Memory / Personalization

<aside>
ℹ️

Phase 1에서는 실제 인증 로직을 구현하지 않지만, Conversation의 소유자 개념은 데이터 모델에 포함한다. `owner_id`는 개발 또는 테스트 식별값으로 사용하며, 이후 인증 도입 시 인증된 사용자 identity와 연결한다.

</aside>

---

# 3. 공통 기능 요구사항

## FR-C01 Source Traceability

검색 가능한 모든 Chunk는 원본 Document까지 추적 가능해야 한다.

### Acceptance Criteria

- 각 검색 가능한 Chunk에는 원본 Document를 식별할 수 있는 정보가 존재한다.
- Retrieval 결과에서 해당 Chunk의 원본 Document를 식별할 수 있다.
- Citation 생성 시 동일한 추적 정보를 사용할 수 있다.

## FR-C02 Conversation Ownership

모든 Conversation은 `owner_id`를 가진다.

### Acceptance Criteria

- Conversation 생성 시 `owner_id`가 저장된다.
- Conversation 조회 시 요청 주체의 `owner_id`와 일치하는 Conversation만 조회 대상으로 반환한다.
- 서로 다른 `owner_id`를 사용한 테스트에서 다른 소유자의 Conversation이 반환되지 않는다.

### Phase 1 제약

Phase 1에서는 `owner_id`의 신뢰성을 OAuth/JWT 등의 Authentication으로 보장하지 않는다. 실제 인증 방식은 후속 단계에서 결정한다.

---

# 4. 기능 목록

| ID | 기능 | Priority |
| --- | --- | --- |
| F-001 | Conversation 생성 및 관리 | P0 |
| F-002 | Message 입력 및 AI 응답 | P0 |
| F-003 | Conversation Context | P0 |
| F-004 | 학교 문서 반입 | P0 |
| F-005 | 문서 처리 및 Indexing | P0 |
| F-006 | Dense Retrieval | P0 |
| F-007 | Grounded Answer | P0 |
| F-008 | Citation | P0 |
| F-009 | Evidence Sufficiency / 근거 부족 처리 | P0 |
| F-010 | Golden Dataset | P0 |
| F-011 | Retrieval Evaluation | P0 |
| F-012 | Generation Evaluation | P0 |

---

# 5. 상세 기능 명세

## F-001 Conversation 생성 및 관리

### 목적

사용자가 AI 대화를 시작하고 Conversation 단위로 Message를 관리할 수 있도록 한다.

### Actor

- 개발자 / 테스트 사용자

### 처리 규칙

1. 새로운 Conversation을 생성한다.
2. Conversation마다 고유 식별자를 생성한다.
3. Conversation에 `owner_id`를 연결한다.
4. 생성 시각을 기록한다.
5. Conversation 조회는 FR-C02를 따른다.
6. 요청 주체가 소유한 Conversation 목록을 조회할 수 있다.
7. Conversation의 Message 기록을 저장 순서로 조회할 수 있다. 과거 답변은 결과 유형과 출처가 반환 당시와 같게 복원된다.
8. Conversation을 영구 삭제할 수 있다. 삭제된 Conversation과 그 Message는 이후 어떤 조회에도 나타나지 않는다.
9. Conversation은 첫 질문에서 결정적으로 파생된 표시용 title을 가진다. title 생성에 모델을 호출하지 않는다.

외부 표현(endpoint, 필드, title 파생 규칙)은 `api-specification.md` §4가 소유한다.

### Acceptance Criteria

- 새로운 Conversation 생성 요청 후 고유 Conversation 식별자가 반환된다.
- 생성된 Conversation에 `owner_id`가 저장된다.
- 생성된 Conversation을 해당 식별자로 다시 조회할 수 있다.
- FR-C02의 Conversation Ownership 기준을 충족한다.
- Conversation 목록에는 요청 주체의 Conversation만 나타난다.
- Message 기록 조회 결과는 저장 순서이며, 각 답변이 어느 질문에 대한 것인지 식별할 수 있다.
- 과거 답변을 Message 기록으로 조회한 결과의 결과 유형과 Citation이, 그 답변이 처음 반환되었을 때와 같다.
- `INSUFFICIENT_EVIDENCE` 답변은 Message 기록에서도 `INSUFFICIENT_EVIDENCE`로 복원된다.
- 삭제한 Conversation의 조회, Message 기록 조회, Chat은 모두 존재하지 않는 Conversation으로 처리된다.
- 첫 질문이 저장된 Conversation의 title은 이후 질문이 추가되어도 바뀌지 않는다.

---

## F-002 Message 입력 및 AI 응답

### 목적

사용자가 Conversation 안에서 자연어 질문을 입력하고 학교 문서를 근거로 한 AI 응답을 받을 수 있도록 한다.

### Phase 1 입력 범위

- 자연어 Query
- Conversation 식별 정보
- Phase 1에서 사용자 임의 파일 첨부는 지원하지 않는다.

### 처리 규칙

1. 사용자 Message를 대상 Conversation에 저장한다.
2. 질문에 대해 Retrieval Pipeline을 실행한다.
3. F-009의 Evidence Sufficiency 판정을 수행한다.
4. `sufficient`인 경우 검색 Context를 이용해 F-007 Grounded Answer를 생성한다.
5. `insufficient`인 경우 F-009의 근거 부족 응답 경로로 처리하며 일반 Grounded Answer를 생성하지 않는다.
6. 근거 기반 답변인 경우 F-008 Citation을 응답과 연결한다.
7. 최종 AI Message 또는 근거 부족 응답을 Conversation에 저장한다.
8. 질문 요청은 client가 만든 요청 식별자(turn_id)로 식별되는 하나의 논리 요청이다(NFR-R03). 같은 요청의 재전송은 질문 · 답변 · AI 실행을 중복시키지 않는다. 식별자의 의미와 재전송 결과는 `api-specification.md` §4.3.1이 소유한다.

### Acceptance Criteria

- 유효한 자연어 질문을 대상 Conversation에 전송할 수 있다.
- 전송된 사용자 Message가 대상 Conversation에 저장된다.
- 처리 완료 후 AI Message 또는 명시적인 근거 부족 응답이 반환된다.
- 반환된 AI Message가 동일 Conversation에 저장된다.
- Phase 1 요청에서 사용자 임의 첨부파일을 입력으로 요구하지 않는다.
- 완료된 요청을 같은 식별자로 다시 보내면 AI를 다시 실행하지 않고 최초와 같은 응답을 받으며, 사용자 Message와 AI Message가 추가되지 않는다.
- 실패한 요청을 같은 식별자로 다시 보내면 사용자 Message가 추가되지 않고, 성공 시 기존 질문에 대한 AI Message가 저장된다.
- 처리 중인 요청을 같은 식별자로 다시 보내면 AI가 다시 실행되지 않는다.
- 같은 식별자를 다른 질문에 쓰면 거부되며 아무것도 저장 · 실행되지 않는다.
- 같은 질문이라도 새 식별자로 보내면 새로운 질문으로 처리된다.

---

## F-003 Conversation Context

### 목적

동일 Conversation 안에서 이전 대화 문맥이 필요한 후속 질문을 처리할 수 있도록 한다.

F-003은 후속 질문을 이전 대화에 비추어 검색 가능한 질의로 해석하는 것까지 포함한다. 독립 질문의 Query Rewrite / Expansion은 제외 범위다(§2.3, PRD §5.1).

### 예시 테스트 케이스

1. 사용자: `중간고사 기간이 언제야?`
2. AI: 날짜 범위를 답변한다.
3. 사용자: `그중 수요일은 며칠이야?`
4. 시스템은 두 번째 질문을 독립 질문으로만 처리하지 않고 동일 Conversation의 이전 정보를 참조한다.

### Acceptance Criteria

- 사전에 정의된 multi-turn 테스트 케이스에서 후속 질문 처리 입력에 동일 Conversation의 이전 대화에서 파생된 Context가 포함된다.
- 해당 Context는 원본 대화 일부, 최근 N턴, 요약 등 최종 선택된 Context Management 전략의 산출물일 수 있다.
- 서로 다른 Conversation의 대화 정보에서 파생된 Context가 후속 질문에 혼합되지 않는다.
- 이전 대화가 없는 첫 질문도 정상적으로 처리할 수 있다.

### Context Management 전략 — 결정됨 (2026-09-24)

아래 항목은 비교 후 결정되었으며, 결정은 `System-Architecture.md` §42.2가 소유한다. 이 문서는 결정을 다시 쓰지 않는다.

- ~~전체 History 사용 여부~~
- ~~최근 N턴 사용 여부 및 N 값~~ (N 값은 `m2-service-baseline.md` §2.9)
- ~~Token budget 기준 Context 선택 여부~~
- ~~Conversation Summary 사용 여부~~

---

## F-004 학교 문서 반입

### 목적

Phase 1에서 사용하는 공개 학교 문서를 D-ask의 관리 대상 Document로 등록한다.

### 지원 대상

- PDF
- 학교 공지
- 학교 규정
- 학사 일정 문서

### 처리 규칙

1. 지원되는 문서를 시스템에 등록한다.
2. 각 Document에 고유 식별자를 부여한다.
3. 원본 출처에 필요한 Metadata를 보존한다.
4. 등록된 Document를 F-005 처리 대상으로 전달할 수 있어야 한다.

### Acceptance Criteria

- 지원 형식의 문서를 등록할 수 있다.
- 등록된 각 Document에 고유 식별자가 존재한다.
- 등록된 Document의 원본 출처를 식별할 수 있다.
- 등록된 Document를 F-005 처리 대상으로 넘길 수 있다.

---

## F-005 문서 처리 및 Indexing

### 목적

등록된 학교 문서를 Retrieval에 사용할 수 있는 형태로 변환한다.

### 논리 Pipeline

```
Document
  ↓
Parsing / Text Extraction
  ↓
Metadata 구성
  ↓
Chunking
  ↓
Embedding
  ↓
Indexing
```

### 처리 규칙

- 처리 결과는 FR-C01 Source Traceability를 만족해야 한다.
- 처리 성공과 실패 상태를 구분할 수 있어야 한다.

### Acceptance Criteria

- 정상 처리된 Document에 대해 하나 이상의 검색 가능한 Chunk가 생성된다.
- 생성된 Chunk가 Retrieval 대상 Index에 등록된다.
- 각 Chunk가 FR-C01 Source Traceability를 만족한다.
- 처리 실패한 Document를 성공 상태와 구분할 수 있다.

---

## F-006 Dense Retrieval

### 목적

사용자 질문과 의미적으로 관련된 학교 문서 Chunk 후보를 검색한다.

### Input

- 사용자 Query
- 검색 가능한 Knowledge Base

### Output

검색된 Chunk 목록. 각 결과는 최소한 다음 정보를 제공할 수 있어야 한다.

- Chunk 식별 정보
- Chunk Content
- 검색 Score
- FR-C01을 만족하는 원본 추적 정보

### Acceptance Criteria

- 유효한 자연어 Query가 입력되면 Retrieval 결과를 반환한다.
- 결과 수는 설정된 `top_k` 이하이다.
- 각 Retrieval 결과에 Chunk 식별 정보와 원본 추적 정보가 존재한다.
- 검색 결과가 없는 경우 빈 결과 상태를 명확하게 반환한다.

### Open Decision

- Embedding Model
- Vector Database / Index 구현
- Similarity Metric
- `top_k` 값

검색 결과가 0개인 `empty retrieval`과 F-009의 `insufficient` 판정 사이의 관계도 F-009 Evidence Sufficiency 정책 결정에서 함께 정의한다. 예를 들어 빈 결과를 자동으로 `insufficient`로 간주할지 여부는 현재 미결정이다.

Retrieval 품질 목표 및 지표는 F-011에서 정의하고 측정한다.

---

## F-007 Grounded Answer

### 목적

Evidence Sufficiency가 충족된 경우 검색된 학교 문서 Context를 근거로 답변을 생성한다.

### 처리 규칙

1. F-006 Retrieval 결과 중 답변 생성에 사용할 Context를 입력받는다.
2. 해당 Context를 답변 생성 입력에 포함한다.
3. 생성된 답변을 F-008 Citation 정보와 연결할 수 있어야 한다.
4. F-009에서 근거 부족으로 판정된 요청은 일반 Grounded Answer 생성 경로를 실행하지 않는다.

### Acceptance Criteria

- Grounded Answer 생성 요청에는 Retrieval에서 선택된 Context가 입력으로 제공된다.
- 생성된 답변과 답변 생성에 사용한 근거 정보를 연결할 수 있다.
- F-009에서 `insufficient`로 판정된 요청은 일반 Grounded Answer 대신 근거 부족 응답 경로로 처리된다.

### 품질 평가

Faithfulness, Groundedness, Answer Relevance 등 답변 품질은 F-012 Generation Evaluation에서 측정한다. 품질 목표값은 기능 AC가 아니라 Evaluation Plan에서 정의한다.

---

## F-008 Citation

### 목적

사용자가 AI 답변의 근거가 된 원본 학교 문서를 확인할 수 있도록 한다.

### 처리 규칙

- Citation은 FR-C01 Source Traceability를 사용한다.
- Citation은 실제 답변 생성에 근거로 사용된 Context와 연결되어야 한다.

### Acceptance Criteria

- 근거 기반 답변에 하나 이상의 Citation을 연결할 수 있다.
- 각 Citation에서 원본 Document를 식별할 수 있다.
- Citation이 가리키는 Chunk 또는 Source를 시스템 내부에서 추적할 수 있다.
- 답변 생성 근거로 사용되지 않은 Document를 Citation으로 표시하지 않는다.
- 사용자는 각 Citation에서 인용된 근거의 원문 텍스트를 확인할 수 있다. 이 텍스트는 원본 문서에서 온 것이며 모델이 생성한 요약이 아니다.
- 과거 답변의 Citation은 Message 기록에서 반환 당시와 같은 내용과 순서로 확인된다.
- Citation은 답변 단위로 연결된다. 답변 본문 안의 위치 표시(inline marker)는 요구하지 않는다.

### 외부 노출 Metadata — 결정됨 (2026-09-23)

Citation에 최종적으로 노출할 Metadata 필드는 **`api-specification.md` §6이 소유한다.** 본 항목의 Open Decision은 그 문서로 닫혔다.

필드 목록을 여기에 병기하지 않는다. 경쟁하는 두 번째 스키마가 생기기 때문이며, F-008이 소유하는 것은 Citation의 **동작과 AC**이지 외부 표현 형식이 아니다.

`GROUNDED_ANSWER`의 최소 Citation 개수는 System Architecture §30이 소유한다.

---

## F-009 Evidence Sufficiency / 근거 부족 처리

### 목적

질문에 답할 충분한 문서 근거가 존재하는지를 답변 생성 전에 명시적으로 판정하고, 근거가 부족한 경우 근거 없는 일반 답변 생성을 차단한다.

### 결정된 정책

Evidence Sufficiency 판정은 **답변 생성과 분리된 관측 가능한 단계**로 존재한다.

논리 흐름:

```
Retrieval
  ↓
Evidence Sufficiency Decision
  ↓
 sufficient ──→ Grounded Answer
 insufficient ──→ Insufficient Evidence Response
```

### 처리 규칙

- 판정 결과는 최소 `sufficient` / `insufficient` 상태로 구분할 수 있어야 한다.
- `insufficient`인 경우 일반 Grounded Answer 생성 경로를 실행하지 않는다.
- 판정 결과는 Evaluation에서 분석할 수 있도록 관측 가능한 형태로 기록한다.

### Acceptance Criteria

- 모든 평가 대상 질문에 대해 Evidence Sufficiency 판정 결과를 확인할 수 있다.
- `insufficient`로 판정된 요청에는 일반 Grounded Answer 대신 명시적인 정보 부족 응답을 반환한다.
- 동일 요청에 대해 판정 결과와 최종 처리 경로를 평가용 기록에서 연결해 확인할 수 있다.

### Open Decision

근거 충분성 판정 방법은 Phase 1 실험을 통해 결정한다.

후보:

- Retrieval Score Threshold
- Top-k Score Distribution 기반 정책
- 별도 Relevance / Answerability 판정
- LLM 기반 Answerability 판정
- 복합 정책

구체적인 판정 알고리즘과 Threshold는 Technical Design / ADR 및 Evaluation 결과를 바탕으로 결정한다.

---

## F-010 Golden Dataset

### 목적

Phase 1 RAG baseline과 이후 Retrieval / Generation 변경을 동일한 기준으로 반복 평가할 수 있는 데이터셋을 구축한다.

### Dataset 구성

모든 평가 항목은 공통으로 다음 정보를 가진다.

- Question
- Question Type
- Evidence Group (`evidence_groups`; Answerability는 이 field에서 파생)

평가 목적에 따라 필수 정보가 추가된다.

- Retrieval 평가 항목: Relevant Document / Evidence 필수
- Generation 평가 항목: Expected Answer 또는 Reference Answer 필수
- Evidence Sufficiency 평가 항목: canonical Evidence Group 필수

Question Type의 구체적인 분류 체계는 Golden Dataset Specification이 소유한다.
Difficulty / challenge는 Golden Dataset canonical field로 저장하지 않고 Retrieval
Benchmark Plan의 규칙에 따라 산출하여 Benchmark Result Artifact에 기록한다.

### Acceptance Criteria

- 모든 평가 항목에 canonical Question Type이 존재한다.
- 동일한 Dataset을 반복 실행하여 결과를 비교할 수 있다.
- Retrieval 평가 대상으로 분류된 모든 항목에는 Relevant Document / Evidence가 존재한다.
- Generation 평가 대상으로 분류된 모든 항목에는 Expected Answer 또는 Reference Answer가 존재한다.
- Evidence Sufficiency 평가 대상으로 분류된 모든 항목에는 canonical Evidence Group이 존재하고 Answerability를 파생할 수 있다.
- 평가 결과를 Question Type별로 분리하여 집계할 수 있다.
- Difficulty / challenge 분석을 수행한 경우 사용한 산출 규칙과 값을 Benchmark Result
  Artifact에서 식별할 수 있다.

---

## F-011 Retrieval Evaluation

### 목적

Dense Retrieval baseline의 검색 품질을 정량적으로 측정하고 이후 Retrieval 변경과 비교할 수 있도록 한다.

### 평가 지표 후보

- Recall@k
- MRR
- NDCG

### Acceptance Criteria

- F-010 Golden Dataset을 사용해 동일한 조건으로 Retrieval 평가를 반복 실행할 수 있다.
- 평가 실행 결과에 사용한 설정과 측정 결과를 기록할 수 있다.
- Retrieval 설정 변경 전후 결과를 동일 Dataset 기준으로 비교할 수 있다.

### Open Decision

최종 평가 지표, `k` 값, Phase 1 목표 수치는 Evaluation Plan에서 결정한다.

---

## F-012 Generation Evaluation

### 목적

검색된 근거를 이용해 생성한 답변의 품질과 근거 충실도를 정량적 또는 반복 가능한 기준으로 평가한다.

### 평가 지표 후보

- Faithfulness
- Groundedness
- Answer Relevance
- Hallucination 관련 지표

### Acceptance Criteria

- F-010 Golden Dataset의 동일 질문 집합으로 Generation 평가를 반복 실행할 수 있다.
- 평가 실행 결과에 사용한 모델 / Prompt / 주요 설정과 측정 결과를 연결해 기록할 수 있다.
- Generation 설정 변경 전후 결과를 동일 Dataset 기준으로 비교할 수 있다.

### Open Decision

- 최종 평가 지표
- 평가 Framework / Judge
- Judge 신뢰성 검증 방법
- Phase 1 목표 수치

위 항목은 Evaluation Plan에서 결정한다.

---

# 6. Phase 1 Open Decisions

| 영역 | 미결정 사항 | 결정 문서 |
| --- | --- | --- |
| Conversation Context | ~~History 범위, N턴, Token budget, Summary~~ **결정됨 (2026-09-24)** | `System-Architecture.md` §42.2 |
| Dense Retrieval | Embedding, Vector Index, Metric, top_k | Technical Design / ADR + Benchmark |
| Evidence Sufficiency | 판정 알고리즘, Threshold | ADR + Evaluation |
| Citation | ~~최종 Metadata Schema~~ **결정됨 (2026-09-23)** | `api-specification.md` §6 |
| Evaluation | 최종 지표, 목표값, Judge / Framework | Evaluation Plan |

---

# 7. 기술 선택 범위

본 기능 명세서에서는 다음 구현 기술을 확정하지 않는다.

- AI Framework
- Backend ↔ AI Service 통신 방식
- Streaming 방식
- Vector Database
- Embedding Model
- LLM
- Chunking 전략
- Queue / Worker 기술
- Evaluation Framework

각 기술은 요구사항을 바탕으로 후보를 비교하고, 필요한 경우 PoC / Benchmark를 수행한 뒤 System Architecture와 ADR에서 결정한다.

Backend Framework는 2026-09-17에 FastAPI로 확정되었다. 결정과 근거는 System Architecture §42.1이 소유하며 본 문서는 이를 참조만 한다.

Client ↔ Backend external API 계약(transport, endpoint, DTO, Citation schema, error contract)은 2026-09-23에 확정되었으며 `api-specification.md`가 소유한다. 위 목록의 `Backend ↔ AI Service 통신 방식`과 `Streaming 방식`은 **여전히 미확정**이며, 두 경계를 혼동하지 않는다.
