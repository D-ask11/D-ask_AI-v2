# D-ask v2 — System Architecture

## 1. 목적

D-ask v2는 다음 두 가지 목적을 가진다.

- 학교 정보와 개인 서비스를 연결하는 개인화 AI Assistant 구축
- 하나의 AI 시스템을 요구사항부터 설계, 구현, 평가, 운영까지 깊게 이해하고 설명할 수 있는 프로젝트 구축

기술은 먼저 선택하지 않는다.

```
문제 정의
→ 요구사항
→ 필요한 Capability 식별
→ 후보 기술 조사
→ Trade-off 비교
→ PoC / Benchmark
→ 선택
→ ADR
→ 구현
→ 측정
```

---

# 2. Phase Roadmap

```mermaid
flowchart LR
    P1["Phase 1<br/>Baseline RAG"]
    P2["Phase 2<br/>Advanced Retrieval"]
    P3["Phase 3<br/>Local LLM Serving"]
    P4["Phase 4<br/>GraphRAG"]
    P5["Phase 5<br/>Agent / MCP / HITL"]
    P6["Phase 6<br/>Memory / Personalization"]

    P1 --> P2 --> P3 --> P4 --> P5 --> P6

    X["Cross-cutting<br/>Evaluation<br/>Benchmark<br/>Observability<br/>Security<br/>ADR"]

    X -.-> P1
    X -.-> P2
    X -.-> P3
    X -.-> P4
    X -.-> P5
    X -.-> P6
```

각 Phase는 이전 Phase의 실패 사례와 측정 결과에서 출발한다.

각 Phase에는 Exit Criteria가 있으며, 이를 충족한 뒤 다음 Phase로 이동한다.

---

# 3. Phase 1 Architecture Style

Phase 1은 **Modular Monolith**로 구성한다.

Backend와 AI를 별도 서비스로 나누지 않는다.

```mermaid
flowchart TB
    Client["Client"]

    subgraph Backend["D-ask Backend — Single Process"]
        API["API Layer"]
        APP["Application"]
        CONV["Conversation"]
        KNOW["Knowledge"]
        AI["AI"]
        INFRA["Infrastructure"]

        API --> APP
        APP --> CONV
        APP --> KNOW
        APP --> AI
    end

    EXT["External LLM / Embedding Provider"]
    STORE["Persistence / Search Store"]

    Client --> API
    INFRA --> EXT
    INFRA --> STORE
```

Phase 1에서는

- 하나의 프로세스
- 하나의 배포 단위
- Backend ↔︎ AI 네트워크 통신 없음
- 모듈 간 함수 호출

을 사용한다.

따라서 Phase 1에서 REST/gRPC/WebSocket 같은 **Backend ↔︎ AI 통신 프로토콜 비교는 하지 않는다.**

서비스 분리가 실제로 발생하는 Phase에서 별도 ADR로 다룬다.

이 유보의 대상은 **Backend ↔︎ AI 경계**다. Client ↔︎ Backend 경계는 별개의 결정이며 `api-specification.md`가 소유한다. 두 경계를 하나의 미결정으로 묶지 않는다.

---

# 4. 핵심 모듈

```
d-ask/
│
├── application/
├── conversation/
├── knowledge/
├── ai/
│   ├── retrieval/
│   ├── generation/
│   ├── evaluation/
│   └── ports/
│
├── infrastructure/
└── bootstrap / composition_root/
```

모듈 경계의 핵심 기준은

> 이 코드가 어떤 이유 때문에 변경되는가?
> 

이다.

---

# 5. Application

## 책임

Application은 Use Case를 조정한다.

대표 Use Case

- UC-001 학교 정보 질문
- UC-002 후속 질문
- UC-003 문서 등록 및 인덱싱

```mermaid
flowchart LR
    Request --> APP["Application"]

    APP --> C["Conversation"]
    APP --> K["Knowledge"]
    APP --> A["AI"]

    C --> APP
    K --> APP
    A --> APP

    APP --> Response
```

Application은 각 모듈의 **내부 알고리즘을 조작하지 않는다.**

예를 들어 다음과 같은 코드는 만들지 않는다.

```
application.retrieval()
application.check_evidence()
application.generate()
```

대신 의미 있는 상위 Use Case를 호출한다.

```
ai.answer_question(...)
knowledge.index_document(...)
```

## 몰라야 하는 것

- 특정 Vector DB
- 특정 LLM SDK
- Embedding 모델
- Retrieval 알고리즘 세부사항
- Chunking 내부 구현
- DB Driver
- ORM 세부사항

---

# 6. Conversation

Conversation은 대화 도메인을 관리한다.

```
Conversation
├─ conversation_id
├─ owner_id
├─ Message[]
│     └─ (ASSISTANT) AssistantResult   당시 반환한 결과의 immutable historical result
└─ Turn[]                             USER Message마다 하나 — 그 질문을 보낸 logical request (§33)
```

## 책임

- Conversation 생성/조회
- Message 저장/조회
- 메시지 순서 유지
- Conversation Ownership
- Assistant Message가 사용자에게 반환된 결과를 복원할 수 있도록, Application이 만든 `AssistantResult`를 Message의 일부로 보존
- 첫 질문에서 결정적으로 파생되는 Conversation title (`api-specification.md` §4.9)
- Logical turn의 상태(PROCESSING / FAILED / COMPLETED)와 turn_id ↔ query 결합 — 상태 전이 규칙은 Conversation이 소유하고, 저장소는 각 전이를 원자적으로 적용한다 (§33 Logical Turn)

Phase 1에서는 `owner_id` 필드를 유지하지만 실제 Authentication은 구현하지 않는다.

따라서 Phase 1 ownership은 **논리적 격리**이며 실제 보안 경계를 보장하지 않는다.

## 몰라야 하는 것

- Retrieval
- Embedding
- Vector Search
- LLM
- Prompt
- Citation
- Evidence Sufficiency

`AssistantResult`는 이 목록의 예외가 아니다. 그것은 "당시 사용자에게 무엇을 반환했는가"라는 과거 사실의 transport-independent 기록이며, Conversation은 그 값을 해석하지 않고 보존만 한다. Conversation은 여전히 Citation의 내부 의미(`evidence_id`, §25), retrieval 결과 구조(§22–§23), 판정 과정(§28–§29), vector store와 ranking을 알지 못한다.

```
AssistantResult
├─ result_type   GROUNDED_ANSWER | INSUFFICIENT_EVIDENCE | STRUCTURED_ANSWER
├─ sources[]     presentation order
│  ├─ title / source_name / source_type / source_uri
│  ├─ page            사용자에게 의미 있는 위치(PDF 물리 페이지). 없으면 없음
│  └─ evidence_text   인용된 evidence의 source-derived text (원문 그대로)
└─ structured?   STRUCTURED_ANSWER에만 있다 (아래)
   ├─ schema_version / kind / status / freshness   Conversation에게 불투명한 값
   ├─ source      kind / name / organization? / cross_check?
   ├─ as_of       근거 데이터를 마지막으로 성공 수집한 시각 (답변 시각이 아니다)
   └─ query / data   JSON object. 형상은 생산자와 외부 계약의 소유다
```

`STRUCTURED_ANSWER`는 문서 검색이 아니라 **구조화 데이터 조회**(예: 학교 공공 API의 급식·학사일정)로 만든 답변을 기록한다. 이 유형은 §30의 AI 결과(`ResponseResult`)가 아니며 `AIExecutionResult`에서 만들어지지 않는다. 문서에서 가져온 근거가 없으므로 `sources`는 항상 비어 있고, 출처는 `structured.source`가 표현한다 — 존재하지 않는 문서를 `ResultSource`로 만들어 `GROUNDED_ANSWER`에 끼우는 것은 인용의 위조이므로 금지한다. Conversation은 `structured`를 해석하지 않고 보존하며, 어떤 lookup도 알지 못한다(`kind`·`status`·`freshness`와 `query`·`data`의 키는 불투명하다). 값의 크기는 `query`와 `data`를 합쳐 UTF-8 128 KiB 이하이며, 넘으면 자르지 않고 거부한다. 외부 의미는 `api-specification.md` §5.4가 소유한다.

`AssistantResult`의 cardinality는 다음과 같다. 이 규칙은 Conversation 도메인(`AssistantResult`)이 강제하며, 저장소에서 복원할 때도 다시 검증한다.

```
GROUNDED_ANSWER        sources >= 1   structured 없음
INSUFFICIENT_EVIDENCE  sources = 0    structured 없음
STRUCTURED_ANSWER      sources = 0    structured 필수
```

`AssistantResult`에는 retrieval 구현 정보(score, ranking state, vector-store 정보), execution-scoped id, chunk / document 식별자, FE 표시용 필드(표시 번호, 형식화된 page label, card 표현)를 저장하지 않는다. 필드의 외부 의미는 `api-specification.md` §6이 소유한다.

---

# 7. Conversation → AI 경계

AI에 `Conversation` 도메인 객체를 직접 넘기지 않는다.

```mermaid
flowchart LR
    C["Conversation Domain"]
    A["Application"]
    DTO["AIInput"]
    AI["AI"]

    C -->|"필요한 대화 조회"| A
    A -->|"AI 전용 DTO 변환"| DTO
    DTO --> AI
```

AI는 다음과 같은 데이터만 받는다.

```
AIInput
├─ original_query
└─ conversation_context
```

AI는 다음 정보를 알 필요가 없다.

```
conversation_id
owner_id
DB PK
ORM Model
created_at
pagination
```

---

# 8. ConversationContext

대화 Context는 원본 Turn과 Summary를 구분한다.

```
ConversationContext
├─ recent_turns: Turn[]
└─ summary?: string
```

```
Turn
├─ role
└─ content
```

`Message[]` 하나로 뭉개지 않는다.

Raw Turn과 Summary는 정보의 성격과 신뢰도가 다르기 때문이다.

```mermaid
flowchart TB
    CC["ConversationContext"]

    CC --> RT["recent_turns<br/>원본 대화"]
    CC --> SUM["summary?<br/>압축된 파생 정보"]

    RT --> REF["참조 해석"]
    SUM --> BG["배경 이해 보조"]
```

### Architecture Rule

`summary`만을 근거로 원본 참조 관계를 확정하지 않는다.

Context Selection은 contextualization에 필요한 최소한의 원본 대화 정보를 보존해야 한다.

---

# 9. Context Selection vs Context Interpretation

두 책임을 분리한다.

## Context Selection

> AI에게 어떤 대화 정보를 넘길 것인가?
> 

Conversation/Application 영역의 책임.

후보

- 전체
- 최근 N턴
- Summary + 최근 N턴

구체 전략은 §42.2에서 확정했다 — 최근 N개 completed exchange의 원문.

## Context Interpretation

> 전달받은 Context를 Retrieval에 어떻게 사용할 것인가?
> 

AI Retrieval 영역의 책임.

```mermaid
flowchart LR
    Q["그럼 주말에도 똑같아?"]
    CTX["이전 대화<br/>생활관 귀사 시간"]
    CQ["생활관 주말 귀사 시간"]

    Q --> CONT["Contextualizer"]
    CTX --> CONT
    CONT --> CQ
```

Query contextualization이 바뀌는 이유는 Retrieval 품질 개선이므로 `ai/retrieval`이 소유한다.

---

# 10. QueryContext

원본 질문을 절대 덮어쓰지 않는다.

```
QueryContext
├─ original_query
├─ contextualized_query?
├─ effective_retrieval_query
└─ context_usage
```

관계

```
effective_retrieval_query
=
contextualized_query ?? original_query
```

첫 질문처럼 contextualization이 필요하지 않으면

```
original_query = "생활관 귀사 시간 알려줘"

contextualized_query = null

effective_retrieval_query
= "생활관 귀사 시간 알려줘"
```

후속 질문이라면

```
original_query
= "그럼 주말에는?"

contextualized_query
= "생활관 주말 귀사 시간"

effective_retrieval_query
= "생활관 주말 귀사 시간"
```

---

# 11. Context Usage Observability

대화가 단순히 존재하는 것과 실제 의미적으로 사용되는 것을 구분한다.

```
ContextUsage
├─ structural_context_present
├─ semantic_context_used
└─ reason
```

예

```
NO_CONTEXT
IRRELEVANT_CONTEXT
CONTEXT_USED
```

첫 질문

```
structural_context_present = false
semantic_context_used = false
reason = NO_CONTEXT
```

이전 대화는 있지만 무관한 질문

```
structural_context_present = true
semantic_context_used = false
reason = IRRELEVANT_CONTEXT
```

후속 질문

```
structural_context_present = true
semantic_context_used = true
reason = CONTEXT_USED
```

이를 통해 Phase 2에서 Query Rewriting 효과를 별도로 평가할 수 있다.

---

# 12. Knowledge

Knowledge는 **학교 지식을 검색 가능한 논리 단위로 구축하는 흐름**을 소유한다.

```mermaid
flowchart LR
    DOC["Document"]
    PARSE["Parse"]
    NORMAL["Normalize"]
    META["Metadata"]
    CHUNK["Chunk"]
    EMB["Embedding Capability"]
    INDEX["Search Index"]

    DOC --> PARSE --> NORMAL --> META --> CHUNK
    CHUNK --> EMB --> INDEX
```

## 책임

- Document
- Parsing
- Normalization
- Metadata
- Chunk
- Document 등록
- Indexing Workflow

Phase 1에서는

```
visibility = public
```

으로 고정한다.

ACL Filtering은 후속 Phase에서 구현한다.

## 몰라야 하는 것

- 구체 Embedding 모델
- Vector DB SDK
- Embedding Provider
- Search Engine SDK
- Qdrant/pgvector 등 제품명

---

# 13. Indexing Ownership

Knowledge가 전체 인덱싱 흐름을 소유한다.

하지만 Embedding/Search 구현 자체를 소유하지 않는다.

```mermaid
flowchart TB
    APP["Application"]

    subgraph KNOW["Knowledge"]
        PIPE["Indexing Workflow"]
        PARSE["Parse"]
        CHUNK["Chunk"]
    end

    EP["EmbeddingPort"]
    SIP["SearchIndexPort"]

    APP --> PIPE
    PIPE --> PARSE --> CHUNK
    CHUNK --> EP
    EP --> SIP
```

개념적으로

```
Knowledge
= 언제 embedding/indexing 해야 하는지 안다.

AI / Port
= 어떤 capability가 필요한지 정의한다.

Infrastructure
= 실제로 어떻게 수행하는지 안다.
```

---

# 14. AI Module

```
ai/
├── retrieval/
├── generation/
├── evaluation/
└── ports/
```

AI는 **AI 품질 때문에 변경되는 로직**을 소유한다.

예

- Query Contextualization
- Retrieval
- Embedding Capability
- Evidence Screening (질문과 evidence 메타데이터로 근거를 제거하는 결정적 규칙, ADR-014 addendum A)
- Evidence Sufficiency
- Context Construction
- Grounded Generation
- Citation
- Evaluation

---

# 15. Embedding Capability

Embedding은 `ai/retrieval` 영역이 소유한다.

이유는 Embedding이 변경되는 주요 이유가:

- Retrieval Recall
- 한국어 검색 성능
- Latency
- Vector Dimension
- Retrieval Model

등 Retrieval 품질과 관련되기 때문이다.

Knowledge는 이 capability를 주입받아 사용한다.

---

# 16. Embedding Representation Invariant

Document Indexing과 Query Retrieval은 **비교 가능한 동일 Retrieval Representation Space**를 사용해야 한다.

반드시 같은 모델이어야 한다는 뜻은 아니다.

```mermaid
flowchart LR
    DOC["Document"]
    DE["Document Encoder"]
    SPACE["Compatible Retrieval Space"]
    QE["Query Encoder"]
    QUERY["Query"]

    DOC --> DE --> SPACE
    QUERY --> QE --> SPACE
```

향후 Port 후보:

```
EmbeddingPort
├─ embed_documents(...)
└─ embed_query(...)
```

---

# 17. Composition Root

Embedding 일관성은 문서 규칙만으로 두지 않고 Composition Root에서 조립한다.

```mermaid
flowchart TB
    CONFIG["Embedding Configuration"]
    ADAPTER["Embedding Adapter"]

    CONFIG --> ADAPTER

    ADAPTER --> KI["Knowledge<br/>Indexing"]
    ADAPTER --> RET["AI<br/>Retrieval"]
```

정확히 같은 객체 인스턴스일 필요는 없다.

하지만 반드시 호환되는 Retrieval Space Configuration을 사용해야 한다.

향후 필요하면 다음 metadata를 통해 runtime validation을 검토한다.

```
embedding_model
embedding_dimension
embedding_space_version
```

---

# 18. Ports

Phase 1 최소 Port는 다음과 같다.

```
EmbeddingPort
SearchPort
SearchIndexPort
LLMPort
ConversationRepositoryPort
```

Search와 Index는 분리한다.

```mermaid
flowchart LR
    K["Knowledge"]
    SI["SearchIndexPort"]

    R["AI Retrieval"]
    S["SearchPort"]

    K --> SI
    R --> S
```

### 이유

```
SearchPort
= 검색(Read)

SearchIndexPort
= Indexing(Write)
```

사용 주체와 변경 이유가 다르기 때문이다.

`ConversationRepositoryPort`는 Conversation/Message의 영속화를 뒤집을 수 있게 하기 위한 Port다. 저장 기술이 바뀌어도(in-process → PostgreSQL, ADR-016) Conversation 도메인이 그대로 동작해야 한다. Conversation 모듈이 Port를 소유하고 구체 구현은 `infrastructure/persistence/`에 둔다(§19).

Search와 달리 read/write를 나누지 않는다. §18이 Search를 나눈 근거는 "사용 주체와 변경 이유가 다르다"인데, Conversation 저장과 조회는 같은 Use Case 안에서 같은 주체가 쓰고 같은 이유로 바뀐다. 근거가 성립하지 않는 곳에 같은 분할을 복제하지 않는다.

LLMPort는 Phase 1 capability 이상으로 확장하지 않는다.

즉 처음부터

```
chat
stream
tool_call
agent
structured_output
...
```

등을 모두 넣은 God Port를 만들지 않는다.

---

# 19. Infrastructure

Infrastructure는 구체 기술 구현이 존재하는 영역이다.

```
infrastructure/
├── persistence/
├── embedding/
├── search/
├── llm/
└── parser/
```

예

```mermaid
flowchart LR
    PORT["SearchPort"]
    ADAPTER["Concrete Search Adapter"]
    PRODUCT["Search Technology"]

    ADAPTER -->|"implements"| PORT
    ADAPTER --> PRODUCT
```

AI가 특정 Vector DB SDK를 직접 import하는 구조는 허용하지 않는다.

---

# 20. 코드 의존 방향

런타임 호출 방향과 코드 의존 방향은 다르다.

## Runtime

```mermaid
flowchart LR
    APP["Application"]
    AI["AI"]
    PORT["Port"]
    ADAPTER["Infrastructure Adapter"]

    APP --> AI --> PORT --> ADAPTER
```

## Code Dependency

```mermaid
flowchart RL
    PORT["Port / Domain"]
    ADAPTER["Infrastructure Adapter"]

    ADAPTER -->|"imports / implements"| PORT
```

구체 구현이 추상 계약에 의존한다.

---

# 21. AIExecutionResult

AI의 내부 실행 결과는 **단계별 결과의 합**으로 구성한다.

```
AIExecutionResult
├─ QueryContext
├─ RetrievalResult
├─ EvidenceDecision
└─ ResponseResult
```

```mermaid
flowchart LR
    Q["QueryContext"]
    R["RetrievalResult"]
    E["EvidenceDecision"]
    RES["ResponseResult"]

    Q --> R --> E --> RES
```

이 구조를 사용하는 이유는 Retrieval/Generation/Evidence를 각각 독립 평가하기 위해서다.

`RetrievalResult`는 이후 단계(Evidence Sufficiency, Generation)가 실제로 받은 결과다. Evidence Screen(§29)이 있으면 screen을 통과한 결과이며, 제거된 근거는 단계 로그(screen 이름, 사유 코드, 제거·반환 개수, 제거된 `document_id`)로 관측한다. Phase 1에서는 `AIExecutionResult`에 제거 기록 필드를 두지 않는다.

---

# 22. RetrievalResult

```
RetrievalResult
├─ evidence: RetrievedEvidence[]
└─ trace: RetrievalTrace
```

Evidence와 Trace는 분리한다.

```
Evidence
= 검색된 결과 그 자체

Trace
= 그 검색이 어떻게 수행되었는가
```

Phase 1 RetrievalTrace는 최소한으로 유지한다.

후보

```
strategy
requested_top_k
returned_count
```

Phase 2에서 필요하면 확장한다.

```
dense_score
sparse_score
fused_score
reranker_score
latency
```

## 22.1 Phase 2 Retrieval 확장 계약 (M4-1)

Phase 2 구현(BM25 / RRF / Reranker) 전에 책임 경계만 확정한다. 구현·기술 선택·파라미터는 정하지 않는다.

```
QueryContext.effective_retrieval_query
 DENSE:   EmbeddingPort → SearchPort(query_vector)                (Phase 1 그대로)
 HYBRID:  EmbeddingPort → HybridReadPort.read(query_vector, query_text)
            └─ PublicationCell.current 1회 읽기 → dense ∥ sparse (같은 generation)
        ↓ HybridLegResults — leg별 document ranking, 문서당 대표 passage 1개
     FusionPolicy → (document_id, fused score)       AI retrieval policy
        ↓ DocumentCandidate — leg별 (rank, passage) 보존
     RerankerPort.score(query, 대표 passages)?        provider port
        ↓ 최종 순서로 evidence_id 부여, top_k
     RetrievalResult
```

| 결정 | 이유 |
|---|---|
| `SearchPort`는 dense 전용으로 불변. hybrid는 `HybridReadPort.read(query_vector, query_text)` 한 번으로 두 leg를 읽는다 | text/vector union은 Phase 1 control 계약을 바꾼다 |
| **한 hybrid request의 두 leg는 같은 publication generation을 읽는다.** adapter가 `PublicationCell.current`를 한 번 읽고 두 index를 그 immutable generation에 대해 검색한다. 두 index는 같은 cell이어야 한다(아니면 조립 거부) | leg별로 current를 읽으면 사이의 publication이 generation N/N+1을 섞는다. 한쪽 leg에만 있는 문서는 정상 hit과 구별할 수 없어 사후 검증으로 잡을 수 없다. port는 일관성만 소유하고 fusion·rerank는 AI에 남는다 |
| leg 출력은 `RetrievalCandidate`(§23 추적 정보 + leg score, `evidence_id` 없음) | `evidence_id`는 execution 범위이고 adapter가 rank로 발급하므로 두 leg가 충돌한다 |
| **Ranking unit = document** (A/B/C 모두). 모든 leg는 `document_score = max(chunk_score)`, 대표 = 최고점 chunk(동률 → 최소 `chunk_id`), 정렬 score desc → `document_id` asc, 문서당 1개 | Phase 1 dense(S0, §2.3)와 같은 의미. chunk 단위 leg는 한 문서가 여러 rank를 차지해 fusion을 부풀린다. dense를 chunk로 바꾸면 M1/M3 비교가 깨진다 |
| **Fusion identity = `document_id`.** `FusionPolicy`는 `(document_id, fused score)`만 반환 | fusion이 evidence를 만들거나 바꿀 수 없다 |
| Fused document는 leg별 기여(rank, 대표 passage)를 따로 보존. 최종 대표 passage = **가장 좋은 rank를 준 leg의 passage**, rank 동률 → 최소 `chunk_id` | leg마다 대표 chunk가 다를 수 있다. cosine과 BM25처럼 scale이 다른 score로 고르지 않는다 |
| `candidate_depth >= top_k` — 위반은 실행 전 거부(설정: 생성 시, 요청: `RequestError`) | top_k를 채울 수 없는 구성은 invalid configuration이다 |
| Fusion은 port가 아니라 `ai/retrieval`의 policy(`FusionPolicy`) | 품질 로직은 AI 소유(§14). store 내부 fusion은 ADR-003 결정이 ranking을 결정하게 만든다 |
| Reranker는 `RerankerPort` — passage별 score만 반환 | model/provider 교체 가능. adapter가 evidence를 누락·대체할 수 없고 정렬·tie-break은 AI가 소유 |
| `RetrievalService`가 orchestration. 모드는 주입된 `HybridComponents`로 결정: `DENSE` / `HYBRID` / `HYBRID_RERANK` | 같은 production code path에서 A/B/C 선택. `DENSE`는 Phase 1 경로를 그대로 실행 |
| Hybrid는 dense로 fallback하지 않는다. 미구현 모드는 모든 entry point(`build_stack`, `build_chat_runtime`, `create_app`)에서 공통 규칙으로 기동 거부 | "hybrid" run이 control을 측정하는 일을 막는다 |
| leg가 문서를 중복 반환하거나 두 leg의 같은 `chunk_id` 기술이 다르면 `SEARCH_STORE` failure. fusion 계약 위반은 거부 | §24 Source Traceability, 동일 P0/C0 chunk 보장 |
| Sparse index는 `prepare_document`의 같은 chunk·metadata를 받아 dense index·registry와 **한 `PublicationCell` transaction**으로 publish | 원자적 publication 불변식 유지 |
| (M4-2) Sparse write port = `SparseSearchIndexPort.index(chunks, metadata)` — `SearchIndexPort`에서 vector만 뺀 형태. tokenizer·scoring·library는 port를 넘지 않는다 | 두 index가 같은 `PreparedDocument`에서 만들어진다. inner module은 sparse 기술을 모른다 |
| (M4-2) Sparse leg는 query term을 공유하는 문서만 반환한다(score 0 = 비매칭). leg 길이 ≤ `top_k` | 비매칭 문서를 `document_id` 순으로 채우면 fusion에 무의미한 rank가 들어간다 |
| (M4-2) Composition Root만 sparse index를 dense index의 cell에 attach한다(`build_hybrid_indexes`). cell invariant가 두 index의 chunk(identity + traceability) 동일성을 publication마다 검사 | 같은 cell은 규약이 아니라 조립으로 강제한다. 누가 transaction을 만들든 split은 publish되지 않는다 |
| ~~(M4-2) `HYBRID` mode는 fusion 구현(M4-3) 전까지 기동 거부를 유지한다~~ → M4-3에서 대체 | 임시 fusion으로 연 mode는 측정 대상이 아닌 것을 측정한다 |
| (M4-3) `FusionPolicy` 구현 = RRF: `Σ 1/(k + rank)`(rank 1-based), leg raw score는 읽지 않는다. 정렬 fused score desc → `document_id` asc. 한 leg만 반환한 문서도 후보이고, 짧거나 빈 leg는 오류가 아니다 | rank만 쓰므로 scale이 다른 dense·sparse score를 비교·정규화하지 않는다 |
| (M4-3) `HYBRID` mode를 production composition에서 연다(dense + BM25 + RRF). `HYBRID_RERANK`는 reranker 구현 전까지 모든 entry point에서 기동 거부 | fusion이 실제로 존재하므로 측정 가능한 mode다. fallback은 여전히 없다 |
| (M4-3) readiness는 `PublicationCell`의 flag 하나다. 같은 cell의 두 leg는 한 번에 ready가 된다 | dense ready / sparse not ready라는 split state를 표현할 수 없게 한다 |
| (M4-3) HYBRID의 `retrieval_score` = 최종 stage score(RRF fused score). DENSE는 cosine. mode 간 비교 가능한 calibrated score가 아니다 | 기존 계약(최종 순서를 만든 stage의 score)을 따른다. external API는 score를 노출하지 않는다 |
| (M4-6) `HYBRID_RERANK`를 production composition에서 연다. `RerankerPort` adapter는 M4-5가 고른 cross-encoder 하나이고, model·revision은 adapter에 pin한다(설정으로 고르지 않는다). 이 mode에서만 생성·load하고, load 실패는 기동 실패다. `retrieval_score` = reranker raw score, 정확한 동률 → fused 순서 | 기존 계약(port는 score만, 정렬·tie-break·truncation은 AI, 최종 stage score)을 그대로 쓴다. 선정은 smoke 근거라 provisional이다. M4-7은 benchmark 측정 결론을 제공했고, production 채택 여부는 M4-8과 ADR-004가 결정한다(아래 M4-8 행) |
| (M4-8) **production default retrieval mode는 `DENSE`다.** `HYBRID`와 `HYBRID_RERANK`는 삭제되지 않았으며 `DASK_RETRIEVAL_MODE`로 명시 선택하는 available mode다. 어느 mode도 다른 mode로 fallback하지 않는다는 위 규칙은 그대로다 | M4-7 canonical comparison(`DENSE_BEST_MEASURED`)에서 더 복잡한 pipeline이 품질 이점을 보이지 못했다. 이는 현재 pilot corpus·Golden v1·frozen protocol에 한정한 결정이며 Dense의 일반적 우월을 뜻하지 않는다. 근거와 한계, 재평가 조건은 `docs/adr/ADR-004-production-retrieval-pipeline.md`가 소유한다 |
| (M4-6) query 허용 범위는 API boundary 하나가 소유한다: 1000 code points(api-specification §4.3), 초과는 retrieval 전 400. mode와 무관하다. model token 한도(BGE pair 2048 등)는 adapter의 내부 budget이며 tensor 생성 전 preflight로 검사하고, 초과는 `SystemFailure` | 사용자 입력 오류가 retrieval을 거쳐 provider failure가 되지 않게 한다(NFR-S01). public 계약이 모델 교체와 결합되지 않는다 |

M4-2 구현 선택(in-house BM25, provisional tokenizer·k1·b)은 `docs/m2-service-baseline.md` §2.12에, M4-3 구현 선택(RRF k = 60, `candidate_depth` = 20, readiness, Document API sparse publication)은 §2.13에 기록한다.

미결정(Phase 2 benchmark가 소유, M4-4 protocol 문서): RRF 상수와 `candidate_depth`의 측정·확정(M4-3 값은 provisional, `FUSION_ID`로 식별), sparse tokenizer·BM25 parameter 최종값(M4-2 값은 provisional, `SCORING_ID`로 식별), reranker 모델·구현값(M4-6 구현값은 provisional), §22 trace 확장. Dense / Hybrid / +Rerank 중 production default는 ADR-004가 `DENSE`로 결정했다(M4-8).

M4-6 구현 선택(model/revision, fp16·CUDA, sequence budget, 실패 경계)은 `docs/m2-service-baseline.md` §2.15에 기록한다.

---

# 23. RetrievedEvidence

```
RetrievedEvidence
├─ evidence_id
├─ document_id
├─ chunk_id
├─ content
├─ source
├─ source_location
└─ retrieval_score?
```

## ID 의미

```
document_id
= 원본 Document의 영속 식별자

chunk_id
= Knowledge Base Chunk의 영속 식별자

evidence_id
= 현재 AI Execution 안에서 Evidence를 식별하는 ID
```

`evidence_id`는 영속 DB ID가 아니다.

```mermaid
flowchart LR
    EXEC["AI Execution"]

    EXEC --> E1["evidence_A_01"]
    EXEC --> E2["evidence_A_02"]

    E1 --> C["chunk_42"]
```

같은 `chunk_42`가 다른 execution에서 검색되면 다른 evidence_id를 가질 수 있다.

---

# 24. Source Traceability

```
SourceRef
├─ source_type
├─ title
├─ source_name
└─ source_uri?
```

`title`은 사용자에게 출처를 보여줄 때 필요한 문서 제목이다. Knowledge가 등록 시점에 이미 보유한 값이므로(F-004 원본 출처 Metadata 보존) 검색 결과가 이를 잃어버리면 API Citation이 제목을 표시할 방법이 없고, §26의 비정규화 Mapper가 복원할 출처도 없다. 추론하거나 파일명에서 만들어내지 않는다.

```
SourceLocation
= 원본 문서 내부에서 해당 Chunk의 위치를 다시 찾을 수 있는 구조
```

Source와 Location은 분리한다.

```
Source
= 어디서 왔는가?

SourceLocation
= 그 원본 안 어디에 있었는가?
```

PDF/HWP/HTML 실제 자료 조사 전에는 SourceLocation의 구체 구조를 확정하지 않는다.

### Invariant

모든 RetrievedEvidence는 원본 Document 및 Chunk까지 역추적 가능해야 한다.

---

# 25. Citation

내부 Citation과 외부 표시 Citation을 분리한다.

## Internal Citation

```
Citation
└─ evidence_id
```

Phase 1에서는 Chunk-level Citation만 지원한다.

```mermaid
flowchart LR
    CIT["Internal Citation"]
    E["RetrievedEvidence"]
    CHUNK["Chunk"]
    DOC["Document"]

    CIT -->|"evidence_id"| E
    E -->|"chunk_id"| CHUNK
    E -->|"document_id"| DOC
```

### Invariant

모든 Citation은 **현재 AIExecutionResult 안의 RetrievedEvidence**를 참조해야 한다.

검색되지 않은 Source를 Citation으로 생성하면 안 된다.

---

# 26. API Citation

APIResponse에서는 사용자에게 필요한 표시 정보를 비정규화한다.

```mermaid
flowchart LR
    AIR["AIExecutionResult"]
    APP["Application projection"]
    AR["AssistantResult"]
    CONV["Conversation (보존)"]
    MAP["API Response Mapper"]
    API["CitationResponse"]

    AIR --> APP --> AR
    AR --> CONV
    AR --> MAP --> API
    CONV -->|"history"| MAP
```

사용자에게 반환되는 결과의 의미는 **한 번만** 결정된다.

```
Application
  AIExecutionResult로부터 transport-independent AssistantResult(§6)를 만든다.
  result_type과 user-facing source evidence semantics(사용자에게 의미 있는 위치,
  인용 evidence text, 순서)를 여기서 결정한다. FE 표시 필드는 만들지 않는다.

Conversation
  AssistantResult를 해석하지 않고 immutable historical result로 보존한다.

API Response Mapper
  live result 또는 stored snapshot(AssistantResult)을 외부 API representation으로 변환한다.
  field 이름, JSON 형태, 표시용 정규화 같은 transport / presentation-specific formatting만 담당하며
  새로운 의미 결정을 하지 않는다.
```

live Chat 응답의 "live result"는 그 turn에 방금 만들어 저장한 `AssistantResult`다. mapper는 citation을 만들기 위해 `AIExecutionResult`를 다시 읽지 않는다. 따라서 live 응답과 history는 같은 값을 같은 mapping으로 표현하며, 두 경로의 citation 의미가 갈라질 수 없다.

`evidence_id`는 내부 execution-scoped ID이므로 외부 API에 노출하지 않으며, `AssistantResult`에도 저장하지 않는다.

구조화 조회 결과(`STRUCTURED_ANSWER`)는 위 흐름의 `AIExecutionResult` 자리에 구조화 조회의 결과가 들어오는 것이며, 나머지 책임은 같다: Application이 `AssistantResult`(`structured` 포함)를 한 번 결정하고, Conversation이 보존하고, mapper는 live 응답과 history를 같은 값으로 표현한다. mapper는 `structured`에 새 의미를 더하지 않는다.

이 절이 소유하는 것은 **경계**다 — 위 세 책임의 분리, 그리고 내부 execution-scoped ID를 외부로 내보내지 않는다는 것.

`CitationResponse`의 **구체 필드 집합은 `api-specification.md` §6이 소유한다.** 기능 명세서 F-008이 노출 metadata를 데이터 명세로 미뤄 둔 Open Decision이 그 문서로 닫혔다. 여기에 필드 목록을 병기하면 경쟁하는 두 개의 스키마가 생기므로 두지 않는다.

---

# 27. Observability Projection

로그 가독성을 위해 내부 Citation 타입에 중복 정보를 넣지 않는다.

대신 Logging Mapper에서 필요한 정보를 조합한다.

```mermaid
flowchart LR
    AIR["AIExecutionResult"]
    LOGMAP["Logging / Observability Mapper"]
    LOG["Structured Log"]

    AIR --> LOGMAP --> LOG
```

따라서

```
Internal Domain
= normalized

API View
= denormalized

Observability View
= denormalized
```

---

# 28. EvidenceDecision

```
EvidenceDecision
├─ status
├─ reason?
└─ confidence?
```

필수 상태

```
SUFFICIENT
INSUFFICIENT
```

`reason`과 `confidence`는 구현 방식이 결정되지 않았으므로 optional이다.

Evidence Sufficiency 방식은 Open Decision이다.

후보

- Retrieval score threshold
- Classifier
- LLM Judge
- Rule + LLM
- 복합 방식

---

# 29. Evidence Sufficiency Pipeline

```mermaid
flowchart TB
    RET["Retrieval"]
    SCR["Evidence Screen(s)<br/>제거만, 결정적, provider 호출 없음"]
    DEC["Evidence Sufficiency"]

    GOOD["Grounded Answer Generation"]
    BAD["Insufficient Evidence Response"]

    RET --> SCR --> DEC

    DEC -->|"SUFFICIENT"| GOOD
    DEC -->|"INSUFFICIENT"| BAD
```

중요

`INSUFFICIENT`는 시스템 실패가 아니다.

정상적인 도메인 결과다.

Evidence Screen은 질문과 evidence의 메타데이터만으로 evidence를 **제거**할 수 있다. 추가·재정렬·변경은 금지된다. 결과가 비면 `EMPTY_RETRIEVAL`로 `INSUFFICIENT`이다. 충분성 판정 방법(Open Decision)과 §30의 정합성·cardinality는 바뀌지 않는다. Screen은 설정으로 끌 수 있고(`DASK_EVIDENCE_SCREENS_ENABLED`, 기본 켜짐), 끄면 이 단계가 없는 파이프라인과 같다.

---

# 30. ResponseResult

```
ResponseResult
├─ response_type
├─ content
├─ citations[]
└─ generation_metadata?
```

Response Type

```
GROUNDED_ANSWER
INSUFFICIENT_EVIDENCE
```

정합성

```
EvidenceDecision = SUFFICIENT
↔
ResponseResult = GROUNDED_ANSWER
```

```
EvidenceDecision = INSUFFICIENT
↔
ResponseResult = INSUFFICIENT_EVIDENCE
```

`INSUFFICIENT_EVIDENCE`에서도 ResponseResult는 존재한다.

단, **Grounded Generation은 실행하지 않는다.**

## Citation Cardinality

```
GROUNDED_ANSWER        citations >= 1
INSUFFICIENT_EVIDENCE  citations = 0
```

**`STRUCTURED_ANSWER`는 이 두 유형과 같은 층의 값이 아니다.** 이 절의 `ResponseType`(AI의 `ResponseResult`)은 위 둘뿐이며, `EvidenceDecision`과의 전단사(정합성)는 그대로다. 구조화 조회는 AI Pipeline을 거치지 않으므로 `AIExecutionResult`·`ResponseResult`·`ResponseType`을 바꾸지 않는다. 사용자에게 반환된 결과를 기록하는 `AssistantResult`(§6)만 세 번째 유형을 가지며, 그 cardinality는 `citations = 0`이고 `structured`가 필수다.

`GROUNDED_ANSWER`는 근거 기반 답변임을 선언하는 type이다. 근거를 하나도 참조하지 않는 `GROUNDED_ANSWER`는 그 선언을 지키지 못하면서 사용자에게는 근거가 있는 것처럼 도달하므로 허용하지 않는다. NFR-AI01(검색된 근거에 없는 사실을 단정하지 않는다)과 NFR-U02(사용자는 Citation으로 근거를 확인할 수 있어야 한다)가 같은 방향을 가리킨다.

`INSUFFICIENT_EVIDENCE`의 0은 §29에서 유도된다. 이 경로는 Grounded Generation을 실행하지 않으므로 답변 근거로 사용된 Evidence가 존재하지 않으며, 사용되지 않은 Evidence를 근거처럼 표시하는 것은 F-008 AC와 NFR-AI03이 금지한다.

**여기서 결정하지 않는 것:** 모델이 "주어진 근거로는 답할 수 없다"고 말하려 할 때의 표현 방식(generation abstention)은 여전히 미결정이다. cardinality를 고정한다고 해서 abstention 경로가 정의되는 것은 아니며, 그 결정은 §30 / F-007 / F-008에 남아 있다.

---

# 31. Failure Boundary

D-ask Phase 1은 실행 결과를 다음 세 종류로 구분한다.

```mermaid
flowchart TB
    EXEC["Execution"]

    EXEC --> NORMAL["정상 Domain Result"]
    EXEC --> REQUEST["Request / Input Error"]
    EXEC --> SYSTEM["System Failure"]

    NORMAL --> G["GROUNDED_ANSWER"]
    NORMAL --> I["INSUFFICIENT_EVIDENCE"]

    SYSTEM --> T["LLM Timeout"]
    SYSTEM --> S["Search Unavailable"]
    SYSTEM --> D["DB Failure"]
    SYSTEM --> P["Parser Failure"]
```

`INSUFFICIENT_EVIDENCE`는 Exception이 아니다.

반대로 다음과 같은 시스템 실패를 `INSUFFICIENT_EVIDENCE`로 변환해서는 안 된다.

```
LLM Timeout
Search Store 장애
Database 장애
Parser Failure
외부 Provider 장애
구조화 데이터 소스(예: 학교 공공 API)의 장애, 또는 낡아서 거절한 캐시
```

이 마지막 항목도 `STRUCTURED_ANSWER`로 바꾸지 않는다. "소스를 지금 믿고 줄 수 없다"는 구성요소 실패이지 질문의 답이 아니다. `STRUCTURED_ANSWER`의 `status`는 소스가 **정상 응답한 결과**(데이터 있음 / 없음 / 아직 게시되지 않음 / 범위 밖)만 표현한다.

### Architecture Rule

> Error taxonomy는 Failure Attribution과 Evaluation 데이터 무결성을 보장하기 위한 Architecture Boundary다.
> 

시스템 실패가 발생하면 정상적인 `AIExecutionResult`를 생성하지 않는다.

따라서 다음 invariant가 성립한다.

> `AIExecutionResult`가 존재한다는 것은 AI Pipeline이 정상적인 Domain Result까지 도달했다는 의미다.
> 

시스템 실패한 Execution은 별도의 실패 기록 및 Observability 대상으로 관리하며 정상 RAG Evaluation 결과로 집계하지 않는다.

---

# 32. Failure Attribution

단계별 결과를 남기는 이유다.

```mermaid
flowchart TB
    CASE["Golden Dataset Case"]

    CASE --> RET["Retrieval"]

    RET -->|"정답 Chunk 없음"| RF["Retrieval Failure"]

    RET -->|"정답 Chunk 있음"| ES["Evidence Sufficiency"]

    ES -->|"잘못 INSUFFICIENT"| EF["Evidence Decision Failure"]

    ES -->|"SUFFICIENT"| GEN["Generation"]

    GEN -->|"잘못된 답"| GF["Generation Failure"]
```

이를 통해

- Retrieval Failure
- Evidence Sufficiency Failure
- Generation Failure
- System Failure

를 구분할 수 있다.

---

# 33. UC-001 — 학교 정보 질문

사용자 질문은 AI 실행 전에 저장한다.

이를 통해 AI 실행이 실패하더라도 사용자가 실제로 질문했다는 Conversation 기록은 보존한다.

Assistant Message는 정상적인 `AIExecutionResult`가 생성된 이후에만 저장한다.

```mermaid
sequenceDiagram
    actor User
    participant API
    participant App as Application
    participant Conv as Conversation
    participant AI
    participant Ret as AI/Retrieval
    participant Search as SearchPort
    participant Evidence as AI/Evidence Sufficiency
    participant Resp as AI/Response Policy

    User->>API: 학교 정보 질문
    API->>App: Question Use Case

    App->>Conv: turn claim — User Message 저장 (FAILED turn이면 재사용)
    Conv-->>App: 저장 완료

    App->>Conv: 필요한 Conversation Context 조회
    Conv-->>App: ConversationContext

    App->>AI: AIInput(original_query, context)

    AI->>AI: Contextualization / Context 관련성 판단
    AI->>Ret: effective_retrieval_query

    Ret->>Search: search(query)

    alt Search 성공
        Search-->>Ret: RetrievedEvidence[]
        Ret-->>AI: RetrievalResult

        AI->>Evidence: evaluate(RetrievalResult)
        Evidence-->>AI: EvidenceDecision

        alt SUFFICIENT
            AI->>Resp: Grounded Answer 생성

            alt LLM / Generation 성공
                Resp-->>AI: GROUNDED_ANSWER + Citation
                AI-->>App: AIExecutionResult
                App->>App: AssistantResult projection
                App->>Conv: Assistant Message + AssistantResult 저장
                App-->>API: APIResponse
                API-->>User: answer + citations
            else LLM / Generation System Failure
                Resp--xAI: System Failure
                AI--xApp: Generation Failure
                App--xAPI: System Error
                API-->>User: 시스템 오류 응답
            end

        else INSUFFICIENT
            AI->>Resp: Insufficient Evidence Response 생성
            Resp-->>AI: INSUFFICIENT_EVIDENCE
            AI-->>App: AIExecutionResult
            App->>App: AssistantResult projection
            App->>Conv: Assistant Message + AssistantResult 저장
            App-->>API: APIResponse
            API-->>User: 제한 응답
        end

    else Search System Failure
        Search--xRet: Search Failure
        Ret--xAI: System Failure
        AI--xApp: Retrieval Failure
        App--xAPI: System Error
        API-->>User: 시스템 오류 응답
    end
```

### Message Persistence Rule

정상 흐름

```
User Message 저장
→ AI 실행
→ AIExecutionResult
→ Assistant Message 저장
```

시스템 실패

```
User Message 저장
→ AI 실행
→ System Failure
→ Assistant Message 저장 안 함
```

저장 조건은 **정상 `AIExecutionResult`의 존재**다. 위 sequence가 `App->>Conv: Assistant Message 저장`을 `App-->>API: APIResponse`보다 앞에 두는 것이 그 의미다 — API Layer의 response mapping(§26)은 저장의 전제 조건이 아니라 저장 이후의 transport 단계다.

뒤집을 수 없는 이유도 같다. Application이 mapping 성공 여부를 알아야 저장할 수 있다면 §20의 의존 방향이 뒤집히고, 이 규칙이 transport로 새어 나가 transport마다 다시 구현되어야 한다.

**Assistant Message 저장 = content와 AssistantResult를 하나의 원자적 쓰기로 저장한다(turn의 COMPLETED 전이와 함께 — 아래 Logical Turn).** 둘을 나눠 저장하지 않는다 — 그 사이의 실패가 출처 없는 `GROUNDED_ANSWER`를 history에 남기면 §30 cardinality가 관측상 깨진다.

**AssistantResult projection(§26)은 저장의 전제 조건이다.** projection이 실패하면(외부 표현이 미결정인 location, `api-specification.md` §6.4 상한을 넘는 evidence) 그 turn은 실패하며 Assistant Message는 저장되지 않는다. User Message만 남는 아래의 실패 상태와 같다. API response mapping은 여전히 저장 이후의 transport 단계이며, 실패할 의미 결정을 갖지 않는다.

따라서 Conversation에는 다음 상태가 존재할 수 있다.

```
User
"생활관 귀사 시간 알려줘"

Assistant
없음 — AI Execution 실패
```

이 상태를 `INSUFFICIENT_EVIDENCE`와 혼동해서는 안 된다.

향후 필요하면 실패 상태를 별도 Message Status 또는 Execution Log로 연결하는 것을 검토한다.

Phase 1에서는 해당 구체 모델을 Open Decision으로 남긴다. 아래 Logical Turn의 FAILED 상태는 재시도를 위한 내부 기록이며, 외부에 노출되는 Message Status를 결정한 것이 아니다.

### Logical Turn (NFR-R03)

Chat 요청 하나는 client가 만든 `turn_id`로 식별되는 **logical turn** 하나다. 계약(의미, 재전송 결과, error)은 `api-specification.md` §4.3.1이 소유한다. 이 절은 그것을 만족시키는 구조를 소유한다.

```
Turn
├─ turn_id          client 생성. conversation 범위에서 유일
├─ user_message_id  그 turn의 질문. turn_id는 이 질문의 content(query)에 영구히 묶인다
├─ status           PROCESSING | FAILED | COMPLETED
└─ claim_token      PROCESSING turn을 claim한 실행 시도(attempt)의 식별자. 그 밖의 상태에서는 없다
```

불변식 — Conversation 도메인 타입이 검사한다.

```
USER Message ↔ Turn         일대일
Turn COMPLETED              ⇔ 그 질문에 Assistant Message가 있다
claim_token 있음             ⇔ Turn PROCESSING
```

상태 전이는 Conversation의 순수 함수이며, 저장소는 각 전이를 **하나의 원자적 단계**로 적용한다.

```
begin_turn     turn 존재 · 상태 · query 결합 확인
               + (새 turn) User Message 저장 + PROCESSING
               + (FAILED) 같은 질문 재사용 + PROCESSING
               PROCESSING → IN_PROGRESS, COMPLETED → 저장된 답 반환, 다른 query → CONFLICT (모두 쓰기 없음)
complete_turn  Assistant Message + AssistantResult 저장 + COMPLETED   (그 claim_token의 PROCESSING turn만)
fail_turn      PROCESSING → FAILED                                   (그 claim_token의 PROCESSING turn만.
                                                                     그 밖에는 아무것도 바꾸지 않는다)
```

**실행 소유권(claim ownership).** turn을 끝낼(complete / fail) 권한은 그 turn을 claim한 실행 시도에만 있다. 각 시도는 claim을 요청하기 **전에** 자기 `claim_token`을 만든다. 저장소가 claim을 공개한 뒤 호출이 예외로 끝나 caller가 claim 여부를 알 수 없는 경우에도, caller는 자기 token을 알고 있으므로 `fail_turn(token)`으로 자기 claim만 해제할 수 있다.

```
stale / claim을 얻지 못한 시도의 fail      아무것도 바꾸지 않는다 — 다른 시도의 PROCESSING을 FAILED로 만들 수 없다
stale / claim을 얻지 못한 시도의 complete  거부된다(TurnClaimLost). 아무것도 저장하지 않는다
COMPLETED turn의 fail                    아무것도 바꾸지 않는다
삭제된 conversation에 대한 쓰기            아무것도 만들지 않는다(재생성 없음)
```

`claim_token`은 서버 내부 실행 식별자다. client 값이 아니며 외부 API와 로그에 나타나지 않는다.

Message Persistence Rule과의 관계:

- User Message는 여전히 AI 실행 **이전에** 저장된다(Invariant 21). 새 turn의 claim이 그 저장이다. FAILED turn의 재시도는 저장된 질문을 재사용하므로 질문이 두 번 저장되지 않는다.
- Assistant Message는 여전히 정상 `AIExecutionResult`와 `AssistantResult`가 있을 때만 저장된다(Invariant 22). 그 저장이 곧 COMPLETED 전이다.
- claim 요청 이후의 어떤 실패도 — claim이 공개된 뒤 호출이 예외로 끝난 경우를 포함해 — 그 시도가 가진 claim을 FAILED로 해제한다. **해제 호출이 실행되고 성공하는 한** 영구 PROCESSING turn은 남지 않는다. COMPLETED turn은 그 뒤의 실패로 되돌아가지 않는다.
- **해제 호출이 실행되지 못하거나 실패하는 경로가 있고, 그때 turn은 PROCESSING으로 남는다.** in-process 저장소에서는 프로세스가 죽으면 저장소도 사라지므로 이 경로가 turn을 남기지 못한다. 영속 저장소는 다르다 — 프로세스 사망(SIGKILL·OOM·정전)과, 프로세스가 산 채로 저장소 장애를 겪어 `fail_turn`도 실패하는 경우가 PROCESSING을 남긴다. 영속 저장소의 복구 계약은 다음이다(ADR-017):
  - 저장소당 **단일 활성 인스턴스**를 저장소 쪽 락(PostgreSQL session advisory lock)으로 강제한다. 락을 얻지 못하면 시작하지 않고, 락을 잃으면 요청 수락을 멈추고 프로세스를 끝낸다.
  - 락을 쥔 프로세스는 **요청을 받기 전에** 저장소의 모든 PROCESSING turn을 FAILED로 되돌리고 claim을 지운다. 락을 쥔 프로세스가 유일한 인스턴스이므로 그 PROCESSING은 모두 죽은 시도의 것이다. USER Message는 남고 Assistant Message는 만들어지지 않는다. 이후 같은 `turn_id` 재시도는 FAILED turn의 재시도(NFR-R03 표)와 같다.
  - 프로세스가 산 채로 남긴 PROCESSING은 자동으로 풀리지 않는다. 재시작이 풀거나, 서비스를 정지한 뒤 운영자 도구가 한 turn을 푼다. 서비스를 켠 채 푸는 방법은 활성 요청과 구별할 수 없어 제공하지 않는다.
  - 이전 claim token으로는 어떤 경우에도 완료·실패할 수 없다. 복구된 turn의 원래 시도가 살아 있어도 답은 저장되지 않는다(`TurnClaimLost`).
- 동시에 도착한 같은 turn의 요청 중 claim에 성공한 하나만 AI를 실행한다(Invariant 29).
- 답이 없는 turn은 completed exchange가 아니므로 Context에 들어가지 않는다(§42.2). 재시도가 성공하면 그 질문의 원래 위치에서 exchange가 된다.

**구조화 조회 분기(R3).** 기능 플래그가 켜진 배포에서는 claim과 Conversation Context 조회 **뒤**, AI 호출 **앞**에서 Application이 질문을 규칙 기반 라우터로 한 번 거른다. 확실한 학교 급식 질문(오늘 · 내일 · 날짜 · 이번 주, §5.4.1)이면 AI Pipeline을 거치지 않고 NEIS 스냅샷 캐시를 조회해 `AssistantResult`(`STRUCTURED_ANSWER`)를 만들고, 그 저장이 곧 `complete_turn`이다 — Message Persistence Rule(Invariant 21 · 22)과 turn 규칙(Invariant 29)이 AI 경로와 똑같이 적용된다. 그 밖의 질문, 그리고 플래그가 꺼진 배포는 위의 경로를 그대로 탄다(`AIPipeline` · `AIExecutionResult`는 이 분기를 모른다). 라우터는 원 질문만 보고 모델을 호출하지 않으며, 요청 처리 중에 NEIS를 호출하지 않는다 — 갱신은 별도 작업이 캐시 파일에 쓰고 서비스는 읽기만 한다. 캐시가 없거나 손상되었거나 거절 한도를 넘으면 System Failure(§31)이며 turn은 FAILED로 끝나고 USER Message는 남는다.

현재 저장소는 in-process이며 claim · 완료의 원자성을 저장소의 write lock으로 얻는다(m2-service-baseline §2.8). turn 기록은 conversation과 같은 수명을 가지므로 보장은 process 수명 동안만 유효하다. 영속 저장소는 `(conversation_id, turn_id)` 유일성과, claim · 완료 각각을 하나의 transaction으로 제공해야 한다 — 구체 설계는 Relational Database 결정(§42)에 속하며 Conversation 영속화에 한해 ADR-016이, 크래시 뒤 PROCESSING의 복구는 ADR-017이 정한다. 영속 저장소의 보장은 프로세스 재시작을 넘어 유효하다.

---

# 34. UC-002 — 후속 질문

Contextualizer는 별도 서비스 또는 별도 외부 컴포넌트가 아니다.

`Query Contextualization`은 `ai/retrieval`이 소유하는 AI 내부 단계다.

따라서 UC-001과 동일한 위상으로 표현한다.

```mermaid
sequenceDiagram
    actor User
    participant App as Application
    participant Conv as Conversation
    participant AI
    participant Ret as AI/Retrieval

    User->>App: "그럼 주말에는?"

    App->>Conv: turn claim — User Message 저장 (FAILED turn이면 재사용)
    Conv-->>App: 저장 완료

    App->>Conv: Conversation Context 조회
    Conv-->>App: recent_turns + summary?

    App->>AI: AIInput(original_query, ConversationContext)

    AI->>AI: Contextualization / Context 관련성 판단

    alt 구조적 Context 없음
        AI->>AI: structural_context_present = false
        AI->>AI: semantic_context_used = false
        AI->>AI: contextualized_query = null
        AI->>Ret: original_query

    else Context 존재하지만 현재 질문과 무관
        AI->>AI: structural_context_present = true
        AI->>AI: semantic_context_used = false
        AI->>AI: contextualized_query = null
        AI->>Ret: original_query

    else Context가 현재 질문에 필요
        AI->>AI: structural_context_present = true
        AI->>AI: semantic_context_used = true
        AI->>AI: contextualized_query 생성
        AI->>Ret: contextualized_query
    end
```

따라서 Retrieval에 전달되는 Query는 항상 다음 규칙을 따른다.

```
effective_retrieval_query
=
contextualized_query ?? original_query
```

### 필수 검증 Case

```
Case A — 첫 질문

"생활관 귀사 시간 알려줘"

structural_context_present = false
semantic_context_used = false
contextualized_query = null

→ original_query 검색
```

```
Case B — 실제 후속 질문

"생활관 귀사 시간 알려줘"
↓
"그럼 주말에는?"

structural_context_present = true
semantic_context_used = true
contextualized_query = "생활관 주말 귀사 시간"

→ contextualized_query 검색
```

```
Case C — Conversation은 있지만 주제 변경

"생활관 귀사 시간 알려줘"
↓
"오늘 급식 메뉴 뭐야?"

structural_context_present = true
semantic_context_used = false
contextualized_query = null

→ original_query 검색
```

---

# 35. UC-003 — 문서 등록 및 인덱싱

UC-003은 기존 구조를 유지한다.

```mermaid
sequenceDiagram
    actor Admin
    participant App as Application
    participant Know as Knowledge
    participant Parser
    participant Embed as EmbeddingPort
    participant Index as SearchIndexPort

    Admin->>App: Document 등록

    App->>Know: index_document(document)

    Know->>Parser: parse(document)
    Parser-->>Know: normalized text

    Know->>Know: metadata 생성
    Know->>Know: chunk 생성

    Know->>Embed: embed_documents(chunks)
    Embed-->>Know: vectors

    Know->>Index: index(chunks, vectors, metadata)
    Index-->>Know: indexing result

    Know-->>App: Document Indexed
```

Application은 다음을 알지 않는다.

```
Chunk 크기
Embedding 모델
Vector Dimension
Search Store 제품
Index Algorithm
```

---

# 36. Phase 1 Logical Architecture

```mermaid
flowchart TB
    CLIENT["Client"]

    subgraph APPZONE["D-ask Modular Monolith"]
        API["API Layer"]

        APP["Application"]

        CONV["Conversation"]

        KNOW["Knowledge<br/>Document / Parse / Chunk<br/>Indexing Workflow"]

        subgraph AIZONE["AI"]
            CTX["Contextualization"]
            RET["Retrieval"]
            ES["Evidence Sufficiency"]
            GEN["Response / Generation"]
            EVAL["Evaluation"]
            PORTS["Ports"]
        end

        INFRA["Infrastructure Adapters"]
        ROOT["Composition Root"]

        API --> APP

        APP --> CONV
        APP --> KNOW
        APP --> AIZONE

        KNOW --> PORTS
        RET --> PORTS

        ROOT --> INFRA
        INFRA --> PORTS
    end

    DB["Relational Persistence"]
    SEARCH["Search Store"]
    EXT["External LLM / Embedding"]

    CLIENT --> API

    INFRA --> DB
    INFRA --> SEARCH
    INFRA --> EXT
```

---

# 37. Architecture Invariants

기존 Invariant에 다음 내용을 명확히 반영한다.

1. Phase 1은 Modular Monolith다.
2. Phase 1에서는 하나의 프로세스와 하나의 배포 단위를 사용한다.
3. Backend와 AI 사이에 가짜 네트워크 경계를 만들지 않는다.
4. Conversation Domain 객체를 AI에 직접 전달하지 않는다.
5. AI에는 필요한 최소 Context만 전달한다.
6. Raw Turn과 Summary를 구분한다.
7. Context Selection은 Contextualization에 필요한 최소 원본 맥락을 보존한다.
8. **Query Contextualization은 별도 서비스가 아니라 AI Retrieval 내부 단계다.**
9. `original_query`는 contextualized query로 덮어쓰지 않는다.
10. Knowledge가 Document Indexing Workflow를 소유한다.
11. Embedding/Search Capability는 Retrieval 변화 축에 속한다.
12. Indexing과 Retrieval은 서로 호환되는 Retrieval Representation Space를 사용한다.
13. AI는 구체 Vector DB/LLM/Embedding 기술을 직접 알지 않는다.
14. 구체 구현은 Infrastructure Adapter에 위치한다.
15. Port와 Adapter는 Dependency Inversion을 따른다.
16. Evidence Sufficiency는 독립적으로 관측 가능한 Pipeline Stage다.
17. Retrieval과 Generation Evaluation을 분리한다.
18. `INSUFFICIENT_EVIDENCE`는 정상 Domain Result다.
19. System Failure를 `INSUFFICIENT_EVIDENCE`로 변환하지 않는다.
20. 정상 `AIExecutionResult`는 Pipeline이 Domain Result까지 성공적으로 도달했을 때만 존재한다.
21. **User Message는 AI Execution 이전에 저장한다.**
22. **Assistant Message는 정상 AIExecutionResult가 존재할 때만 저장한다.**
23. 모든 RetrievedEvidence는 Document/Chunk/원본 위치로 역추적 가능해야 한다.
24. Citation은 현재 AIExecutionResult에 존재하는 Evidence만 참조할 수 있다.
25. 내부 Citation은 정규화한다. 사용자에게 반환되는 결과의 의미는 Application이 `AssistantResult`로 한 번 결정하고 Conversation이 보존한다. API/Logging View는 그 결과를 표현으로만 변환한다(§26).
26. Shared Kernel은 Phase 1에서는 만들지 않는다.
27. Shared Dependency가 증가할 경우 Shared Kernel 도입을 재검토한다.
28. 서비스 분리는 실제 운영 Trigger가 발생했을 때 검토한다.
29. 하나의 logical turn(conversation_id, turn_id)에 대해 AI 실행은 동시에 최대 하나이며, COMPLETED turn은 다시 실행하지 않는다. turn의 claim과 완료는 각각 원자적이며, PROCESSING turn은 그것을 claim한 실행 시도만 완료하거나 실패로 만들 수 있다(§33 Logical Turn).
30. Evidence Screen은 evidence를 제거만 한다(추가·재정렬·변경 금지). 응답 유형과 citation cardinality(§30)는 screen의 영향을 받지 않는다.
31. `STRUCTURED_ANSWER`는 AI Pipeline의 결과가 아니다. `AIExecutionResult`·`ResponseResult`·`ResponseType`은 두 유형(`GROUNDED_ANSWER`, `INSUFFICIENT_EVIDENCE`)만 가지며, 구조화 조회의 결과는 Application이 `AssistantResult`로 투영한다. 문서가 아닌 출처를 `ResultSource`(citation)로 표현하지 않는다.
32. 구조화 데이터 소스의 실패는 System Failure다(§31). 이를 `STRUCTURED_ANSWER`나 `INSUFFICIENT_EVIDENCE`로 바꾸지 않으며, 그 반대도 같다.

---

# 38. Phase 3 Service Extraction Trigger

다음 조건이 실제로 나타날 경우 AI Service 분리를 검토한다.

- Local LLM이 별도 GPU 서버에서 실행됨
- Backend와 AI의 실행 환경이 크게 달라짐
- AI Dependency가 Backend 환경을 지나치게 복잡하게 만듦
- Backend와 AI의 배포 주기가 달라짐
- AI만 독립적으로 Scale-out해야 함
- AI 장애를 Backend와 격리할 필요가 생김
- 프로세스 분리가 운영상 실질적인 이점을 제공함

하나의 조건만으로 자동 분리하지 않는다.

여러 Trigger와 실제 비용/효과를 종합 평가한 뒤 ADR을 작성한다.

---

# 39. Phase 3 예상 Evolution

```mermaid
flowchart LR
    subgraph B["Application Backend"]
        APP["Application"]
        CONV["Conversation"]
        KNOW["Knowledge"]
    end

    subgraph AI["AI Service"]
        RET["Retrieval"]
        ES["Evidence"]
        GEN["Generation"]
        EVAL["Evaluation"]
    end

    LLM["Local LLM Serving"]
    GPU["GPU"]

    B -->|"Protocol TBD"| AI
    AI --> LLM --> GPU
```

이 시점에서 처음으로 다음을 비교한다.

```
REST
gRPC
Streaming Protocol
Async Messaging
```

Phase 1에서는 결정하지 않는다.

이 비교의 대상은 위 다이어그램의 `Protocol TBD`, 즉 **Backend ↔ AI** 경계다. Client ↔ Backend 경계는 Phase 1에서 이미 REST/JSON으로 확정되어 있으며(`api-specification.md` §2), 그 결정은 여기의 비교를 선점하지 않는다.

---

# 40. Phase 1 Architecture Exit Criteria

다음 항목이 닫히면 System Architecture v1을 확정한다.

- [x]  Architecture Style
- [x]  Module Boundary
- [x]  Dependency Direction
- [x]  Conversation ↔ AI Context Contract
- [x]  QueryContext
- [x]  AIExecutionResult
- [x]  RetrievedEvidence
- [x]  Citation Contract
- [x]  EvidenceDecision
- [x]  ResponseResult
- [x]  Error Boundary
- [x]  Composition Root 원칙
- [x]  Port 종류
- [x]  UC-001 Sequence 검증
- [x]  UC-002 Sequence 검증
- [x]  UC-003 Sequence 검증

다음 단계에서는 세부 타입을 무한히 설계하지 않는다.

---

# 41. 다음 단계 — Technology Selection / ADR

기술은 Architecture가 요구하는 Capability에 따라 선정한다.

우선순위는 특정 Framework가 아니라 **RAG 핵심 Capability**다.

```mermaid
flowchart LR
    ARCH["Architecture"]
    CAP["Required Capabilities"]
    CAND["Technology Candidates"]
    TEST["PoC / Benchmark"]
    ADR["ADR"]
    IMPL["Implementation"]

    ARCH --> CAP --> CAND --> TEST --> ADR --> IMPL
```

기술 후보 검토 순서:

```
1. Embedding + Search Store
2. Parsing / Chunking
3. LLM Provider
4. Evaluation Framework
5. Relational Database
6. Backend Framework
7. Observability Stack
```

1~3은 완전히 독립적으로 결정하지 않는다.

특히:

```
Embedding
↕
Search Store
↕
Chunking
```

은 Retrieval 품질과 Phase 2 확장성 때문에 조합 단위로 비교한다.

---

# 42. 현재 Open Decisions

다음 항목은 System Architecture v1에서 의도적으로 확정하지 않는다.

```
Vector/Search Store 제품
Embedding Model
Embedding Provider
Chunking Strategy
Parser Technology
LLM Provider
Evidence Sufficiency Algorithm
Retrieval Score Representation
Evaluation Framework
Observability Stack
Backend ↔ AI Network Protocol
```

**Relational Database — Conversation 영속화에 한해 확정 (2026-10-14, ADR-016 Accepted).** Conversation / Message / Turn / CitationSnapshot의 영속 저장소는 PostgreSQL이다(도구: Alembic + SQLAlchemy Core + psycopg 3, 선택 extra). 이 확정은 다음을 **포함하지 않는다.**

```
검색 저장소 / pgvector / ANN             ADR-003 (이 확정과 분리)
Crash recovery (PROCESSING Turn)         ADR-017 (Accepted, 2026-10-14; 이 확정과 분리된 결정. §33)
운영 DB 적용                              ADR-016 A-6 (별도 승인 — 아직 없음)
Document / Chunk 영속화                   후속 (persistence-design)
```

운영 환경은 이 확정 이후에도 in-process 저장소로 동작한다. 코드가 운영 환경에서 PostgreSQL 선택을 거부한다(ADR-016 §10.3).

`Backend ↔ AI Network Protocol`은 §3 / §39가 유보한 항목 그대로이며 **Client ↔ Backend 프로토콜과 다른 결정이다.** 후자는 `api-specification.md`가 소유하고 이미 확정되어 있다. 전자가 여기서 열린 채로 남아 있는 것은 Phase 1에 그 경계 자체가 존재하지 않기 때문이다.

각 항목은 필요 시 다음 과정을 따른다.

```
Requirement
→ Candidates
→ Trade-off
→ Benchmark / PoC
→ Decision
→ ADR
```

---

## 42.1 Backend Framework — 확정 (2026-09-17)

```
Backend Framework = FastAPI
Python = 3.12
```

이 절이 Backend Framework 결정의 canonical owner다. NFR §15와 기능 명세서 §7은 이 결정을 소유하지 않으며 여기를 참조한다.

**왜 §41 순서보다 먼저 결정했는가.** §41은 Backend Framework를 6번에 두고 RAG capability를 앞세운다. Baseline RAG application skeleton을 구현하려면 framework boundary가 먼저 있어야 하므로 이 항목만 순서를 앞당겼다. 이 선택은 Embedding / Search Store / LLM Provider 결정을 **선점하지 않는다** — framework는 §18의 Port 뒤에 있는 기술을 고르지 않으며, 그 기술들은 각자의 ADR이 계속 소유한다.

**적용 범위.** framework 의존성은 API Layer에만 존재한다(§3, §36). `application` / `conversation` / `knowledge` / `ai`는 framework를 import하지 않으며, Invariant 13~15의 의존 방향은 그대로 유지된다.

**별도 ADR을 만들지 않는 이유.** 기존 ADR(001 embedding / 002 parser·chunking 예약 / 003 search store)은 후보 비교와 benchmark 근거를 입력으로 하는 결정이다. Backend Framework는 §41이 "framework는 그릇"이라고 규정한 항목이고 retrieval/generation 품질 근거를 입력으로 하지 않으므로, 빈 Considered Options와 Rationale을 가진 ADR skeleton을 추가하는 대신 이 절에 기록한다. 아래 Revisit Trigger가 발생하면 그때 ADR로 승격한다.

**Revisit Triggers.**

```
T1. Phase 3 service extraction (§38) — Backend ↔ AI 통신 프로토콜 결정과 결합될 때
T2. Streaming 지원 방식이 확정되어 framework 요구가 달라질 때 (PRD §5.1)
T3. Phase 1 요구를 FastAPI가 충족하지 못하는 구체 사례가 관측될 때
```

이 문서를 기준으로 Phase 1 구현에 필요한 구조적 경계는 확정하며, 이후의 기술 선택은 별도 ADR에서 관리한다

---

## 42.2 Conversation Context Selection Strategy — 확정 (2026-09-24)

이 절이 F-003 Context Management 전략의 canonical owner다. 기능 명세서 F-003 / §6은 이 결정을 소유하지 않으며 여기를 참조한다. §8 / §9 / §10 / §11 / §34의 계약은 바뀌지 않는다 — 이 절은 그 계약 안에서 열려 있던 선택만 닫는다.

### Context Selection (§9, Application)

```
selection   최근 N개 completed exchange의 원문 Turn
exchange    User Message + 그 Message에 대한 Assistant Message (reply_to로 연결)
순서         exchange는 User Message 순서, exchange 안에서는 USER → ASSISTANT
summary     사용하지 않는다 (ConversationContext.summary = null)
N           ≥ 1. 값은 service baseline이 소유한다 (m2-service-baseline §2.9)
```

**단위가 message가 아니라 completed exchange인 이유.** §33에 따라 AI 실행이 실패한 턴은 User Message만 남는다. Assistant Message가 있는 턴만 세면 실패한 실행이 정상 답변처럼 Context에 들어가는 일이 구조적으로 없다. 짝은 인접 순서가 아니라 `reply_to`로 맺는다 — 같은 Conversation에서 두 턴이 동시에 진행되면 `U1, U2, A1, A2`로 저장될 수 있고, 인접 짝짓기는 A1을 U2에 붙인다.

**항상 성립하는 것.**

```
Context는 현재 User Message를 저장한 뒤 다시 읽은 Conversation에서 선택한다 (§33 / §34 순서)
현재 User Message와, 저장 순서상 그 뒤에 온 질문의 exchange는 포함되지 않는다
다른 owner / 다른 Conversation의 Turn은 포함되지 않는다 (FR-C02, F-003 AC)
Turn은 role과 content만 가진다 (§7)
```

### 비교한 후보

| 후보 | 정확성 | 결정성 | 복잡도 | Context 증가 | 판단 |
|---|---|---|---|---|---|
| A. 전체 history | 참조 해석에 필요한 정보는 항상 포함되지만 무관한 오래된 주제도 포함된다 | 결정적 | 낮음 | 대화 길이에 비례해 무한 증가 | Invariant 5("필요한 최소 Context")와 충돌 |
| **B. 최근 N개 completed exchange** | canonical 후속 질문 예시(F-003, UC-002, §9, §34)는 모두 직전 exchange만 참조한다 | 결정적 | 낮음 | N으로 상한 | **채택** |
| C. token budget / summary | 긴 대화에 유리할 수 있다 | tokenizer·요약 모델에 의존 | 높음 (tokenizer 선택, 요약 생성, §8 규칙 검증) | 상한 있음 | 근거 없이 복잡도를 도입한다. summary는 §8상 참조 해석 근거가 될 수 없다 |

B는 N만 늘리면 A에 가까워지고, C가 필요하다는 근거(아래 Revisit Trigger)가 생기면 `ConversationContext.summary`가 이미 그 자리를 갖고 있다. 선택을 바꾸는 것은 Application의 selection 함수와 설정값의 변경이다.

### Context Interpretation (§34, AI Retrieval)

§34 Case B / Case C의 구분 — 현재 질문이 이전 대화에 기대는지, 주제가 바뀌었는지 — 은 규칙으로 정직하게 판정할 수 없다. 예를 들어 "직전 질문을 항상 이어 붙인다"는 규칙은 모든 주제 변경을 `CONTEXT_USED`로 기록하게 되어 §11의 구분을 무의미하게 만든다. 따라서 Phase 1 contextualizer는 **`LLMPort` 한 번의 호출**로 관련성 판정과 standalone query 생성을 함께 수행한다.

```
Case A  recent_turns 없음     → provider 호출 없이 NO_CONTEXT
Case B  LLM이 context 사용 판정 → CONTEXT_USED, contextualized_query 생성
Case C  LLM이 context 불필요 판정 → IRRELEVANT_CONTEXT, contextualized_query = null
출력 불량 / provider 실패      → System Failure (LLM). Case C로 강등하지 않는다
```

**PRD Phase 2 "Query Rewrite / Expansion"과의 경계.** 범위 경계는 PRD §5.1 / 기능 명세서 §2.3·F-003이 소유한다 — 대화 의존 해석은 Phase 1, 독립 질문 대상 재작성·확장은 Phase 2. 이 절은 그 Phase 1 부분의 동작만 정한다: **첫 질문(Case A)과 주제가 바뀐 질문(Case C)은 재작성하지 않는다.**

**Generation.** grounded prompt는 `original_query`를 답할 질문으로 유지하고(§10), `contextualized_query`는 Case B에서만 값이 있는 해석 보조로 함께 전달한다(Case A / C에서는 null). 두 값 모두 사용자 입력 또는 모델 출력이므로 prompt 구조와 분리된 데이터로 전달한다(형식은 service baseline §2.6). 이전 Assistant 답변 원문은 generation prompt에 넣지 않는다 — 모델 출력이 `[근거]` 밖의 사실처럼 쓰이는 것을 막기 위해서다(NFR-AI01).

prompt 문구, provider·model, N 값은 이 절이 소유하지 않는다. 앞의 둘은 service baseline(§2.6 / §2.9)과 LLM Provider Open Decision(§42)이, N은 service baseline §2.9가 소유한다.

**Revisit Triggers.**

```
C1. multi-turn 평가 데이터가 생겨 직전 exchange 밖을 참조하는 후속 질문의 실패가 관측될 때 (N / 전략 재검토)
C2. 선택된 Context가 LLM context window 또는 비용 한도를 넘는 사례가 관측될 때 (token budget 재검토)
C3. contextualization의 Case B/C 오판이 retrieval 실패의 주요 원인으로 측정될 때 (판정 방식 재검토)
C4. Phase 3 local serving으로 contextualization 호출 비용·지연 구조가 달라질 때
C5. Relational Database ADR로 conversation 저장 방식이 바뀔 때 (exchange 조회 방식 재검토)
```
