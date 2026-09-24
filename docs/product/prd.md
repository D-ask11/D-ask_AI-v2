# 0. 핵심 메시지

> D-ask의 최종 비전은 개인화 AI Assistant지만, **현재 제품 범위는 신뢰할 수 있는 학교 문서 RAG baseline을 만드는 것**이다.

이 문장이 이 문서 전체의 방향을 규정한다. 범위를 좁힌 것은 능력의 한계가 아니라 **의도적 판단**이며, 각 단계마다 "왜 다음 기술이 필요했는지"를 실패 사례와 측정으로 설명하기 위한 전략이다.

---

# 1. 제품 개요

## 1.1 제품명

D-ask v2

## 1.2 한 줄 설명

D-ask v2는 학교에 분산된 정보를 자연어로 탐색하고 근거와 함께 답변받을 수 있도록 하는 AI Assistant이며, 현재 Phase 1에서는 공개 학교 문서를 대상으로 신뢰할 수 있고 측정 가능한 RAG baseline을 구축한다.

## 1.3 배경

학교생활에 필요한 정보는 하나의 시스템에 정리되어 있지 않고 여러 위치와 형태로 분산되어 있다.

예를 들면 다음과 같다.

- 학교 홈페이지 및 공지사항
- 학교 규정
- PDF, HWP/HWPX 등의 문서
- 학사일정
- 각종 안내문
- 향후 연동 가능한 Notion, Google Calendar, GitHub 등의 외부 서비스

사용자는 원하는 정보를 찾기 위해 먼저 정보가 어디에 있는지 파악한 뒤, 해당 페이지나 문서를 직접 탐색해야 한다. 또한 정확한 문서명이나 표현을 모르는 경우 기존 키워드 검색만으로 원하는 정보를 찾기 어려울 수 있다.

D-ask의 장기적인 목표는 이러한 학교 정보와 사용자의 개인 서비스를 하나의 자연어 인터페이스에서 활용할 수 있는 개인화 AI Assistant를 만드는 것이다.

단, D-ask v2에서는 처음부터 전체 기능을 구현하지 않는다.

먼저 공개 학교 문서를 대상으로 **정보를 정확하게 검색하고, 검색된 근거를 기반으로 답변하며, 그 품질을 실제로 측정할 수 있는 Baseline RAG 시스템**을 구축한다.

이 Baseline에서 발생하는 실패 사례와 측정 결과를 이후 Advanced Retrieval, GraphRAG 등 후속 Phase의 기술적 필요성을 판단하는 근거로 사용한다.

---

# 2. 문제 정의

### 2.1 정보 분산 → (Phase 1, 이후 지속 확장)

학교생활에 필요한 정보는 공지사항, 규정, 학사일정, 각종 첨부 문서 등 여러 위치와 형식에 분산되어 있다.

사용자는 원하는 정보를 얻기 전에 정보의 위치를 알아야 하고, 여러 페이지와 문서를 직접 탐색해야 한다.

Phase 1에서는 우선 **공개 학교 문서**를 하나의 Knowledge Base에서 검색할 수 있도록 하여 이 문제의 기본 범위를 해결한다.

향후 Phase에서는 개인 서비스와 추가 데이터 소스를 연결하여 검색 가능한 정보 범위를 확장한다.

### 2.2 검색의 한계 → (Phase 1)

기존 키워드 검색은 사용자가 문서에 사용된 정확한 표현을 모르는 경우 원하는 정보를 찾기 어렵다.

예를 들어 사용자는

> "다음 주 학교 쉬는 날 있어?"
> 

처럼 질문할 수 있지만, 실제 문서에는 `학사일정`, `재량휴업일` 등의 다른 표현으로 기록되어 있을 수 있다.

Phase 1에서는 Dense Retrieval을 이용한 Baseline을 구축하고 실제 검색 성능과 실패 사례를 측정한다.

Phase 2에서는 Phase 1에서 발견한 문제를 기반으로 Advanced Retrieval 후보를 비교하고 검색 품질 개선 여부를 검증한다.

### 2.3 정보 신뢰성 → (Phase 1)

AI가 자연스러운 답변을 생성하더라도 사용자가 답변의 근거를 확인할 수 없다면 학교 정보 시스템으로 신뢰하기 어렵다.
따라서 D-ask는 검색된 학교 문서를 기반으로 답변을 생성하고, 사용자가 답변의 근거가 되는 출처를 확인할 수 있도록 해야 한다.
또한 단순히 기능이 동작하는 것에서 끝나지 않고 Retrieval과 Generation 품질을 분리하여 측정한다.

### 2.4 서비스 간 단절 → (Phase 5)

정보 탐색 이후 실제 행동은 서로 다른 서비스에서 수행해야 한다.
예를 들어 사용자는 일정을 확인한 뒤 Calendar를 직접 열어 일정을 등록하거나, 프로젝트 상태를 확인하기 위해 GitHub를 별도로 방문해야 한다.
이 문제는 Phase 1의 범위가 아니다.
Phase 5에서 Agent, Tool Calling, MCP 및 외부 서비스 연동을 통해 정보 탐색과 실제 행동을 하나의 대화 흐름으로 연결하는 것을 검토한다.

---

# 3. 목표

## G1. 통합된 학교 Knowledge System 구축 — **현재 / Phase 1부터**

분산된 공개 학교 문서를 하나의 AI 인터페이스에서 탐색할 수 있도록 한다.

후속 Phase에서는 개인 및 외부 서비스 데이터까지 Knowledge 범위를 확장한다.

## G2. 근거 기반 AI 답변 제공 — **현재 / Phase 1**

사용자의 질문과 관련된 학교 정보를 검색하고 이를 기반으로 답변하며, 사용자가 답변의 출처를 확인할 수 있도록 한다.

## G3. 대화형 정보 탐색 — **현재 / Phase 1**

단발성 질문뿐 아니라 하나의 Conversation 안에서 문맥이 이어지는 질문과 답변을 지원한다.

장기적인 사용자 기억은 Phase 6에서 별도로 다룬다.

## G4. 개인화된 AI Assistant 제공 — **후속 / Phase 6**

사용자의 일정, 프로젝트, 연결된 서비스, 필요한 Memory 및 권한 정보를 활용하여 사용자별로 적절한 결과를 제공한다.

## G5. 외부 서비스와의 연동 — **후속 / Phase 5**

Notion, Google Calendar, GitHub 등의 외부 서비스를 조회하고 필요한 작업을 수행할 수 있도록 한다.

## G6. 안전한 AI Action 수행 — **후속 / Phase 5**

AI가 외부 서비스에서 작업을 수행할 경우 Backend에서 권한을 검증하고, 중요한 Write Action은 Human in the Loop를 통해 사용자 승인을 거치도록 한다.

## G7. 측정 가능한 AI 시스템 구축 — **현재 + Cross-cutting**

검색 및 답변 품질을 정량적으로 평가하고, 실험 조건과 결과를 재현 가능한 형태로 기록한다.

각 Phase의 기술 도입 여부는 가능한 경우 실패 사례와 Benchmark 결과를 근거로 판단한다.

---

# 4. 대상 사용자

## 학생

Phase 1의 주요 사용자는 공개 학교 정보를 자연어로 빠르게 탐색하고 싶은 학생이다.

예

> "생활관 귀사 시간이 몇 시야?"
> 

> "중간고사 기간이 언제야?"
> 

> "이 규정에서 노트북 사용 관련 내용 찾아줘."
> 

## 교사 / 관리자

장기적으로는 교사와 관리자도 D-ask의 대상 사용자가 될 수 있다.

다만 **Phase 1에서는 공개 학교 문서만 다루므로 사용자 역할에 따른 Knowledge 접근 권한 차이를 구현하지 않는다.**

교사 전용 문서, 개인 문서 등 권한이 필요한 Knowledge는 후속 Phase에서 ACL과 함께 다룬다.

---

# 5. 현재 제품 범위 (Phase 1)

## 5.1 Conversation

사용자는 자연어로 질문하고 D-ask의 답변을 받을 수 있다.

하나의 Conversation 안에서 이전 대화의 문맥을 활용한 연속 질문을 지원하며, Conversation과 Message 기록을 관리한다.

연속 질문 지원에는 **후속 질문을 이전 대화에 비추어 독립적으로 검색 가능한 질의로 해석하는 것**(conversation-dependent contextualization)이 포함된다. 이는 Phase 1 범위다. 반면 대화와 무관하게 **독립 질문 자체의 검색 품질을 높이기 위한** Query Rewrite / Query Expansion / HyDE는 Phase 2 범위다(§6). 두 범위의 경계는 대화 의존 여부이며, 동작 방식은 `System-Architecture.md` §42.2가 소유한다.

실시간 Streaming의 구체적인 지원 방식과 프로토콜은 후속 기술 설계에서 결정한다.

## 5.2 공개 학교 문서 Q&A

Phase 1에서 검증된 공개 학교 문서를 Knowledge Base로 구성하고, 사용자가 해당 정보를 자연어로 질문할 수 있도록 한다.

개인 문서나 권한이 필요한 문서는 Phase 1 대상에서 제외한다.

## 5.3 Baseline Retrieval

사용자 질문과 의미적으로 관련된 학교 문서를 찾을 수 있는 최소 Baseline Retrieval 시스템을 구축한다.

Phase 1에서는 Dense Retrieval을 Baseline으로 사용하며, 고급 검색 기법의 도입은 Phase 1의 실패 사례와 Benchmark를 기반으로 Phase 2에서 검토한다.

## 5.4 Grounded Answer

AI는 검색된 학교 문서를 근거로 답변을 생성한다.

충분한 근거를 찾지 못한 경우 근거가 없는 내용을 확정적으로 생성하는 것보다 정보 부족을 사용자에게 전달할 수 있어야 한다.

## 5.5 Citation

AI 답변과 함께 해당 답변의 근거가 되는 원본 문서 정보를 확인할 수 있도록 한다.

Citation에 포함할 정확한 metadata 구조는 데이터 및 시스템 설계 과정에서 결정한다.

## 5.6 Document Ingestion

공개 학교 문서를 Knowledge Base에 반입하여 검색 가능한 형태로 처리할 수 있어야 한다.

Phase 1에서는 **수동 반입을 허용**하며, 자동 수집 및 Incremental Indexing은 현재 범위에 포함하지 않는다.

Parsing, OCR 등 구체적인 처리 방식은 실제 학교 데이터 조사 이후 결정한다.

## 5.7 Evaluation Baseline

Phase 1에서 실제 학교 문서를 기반으로 Golden Dataset을 구축한다.

이를 이용하여 Retrieval과 Generation을 분리 평가하고, 이후 Phase의 변경 사항을 동일한 기준에서 비교할 수 있는 Baseline을 만든다.

평가 방법, 데이터셋 규모 및 구체적인 목표 수치는 Phase 1 Plan에서 정의한다.

---

# 6. Future Product Capabilities (후속 Phase)

최종 비전을 구성하지만 **현재 scope가 아닌** 기능들. 상세는 Product Roadmap 및 각 Phase Plan 문서에서 다룬다.

- Advanced Retrieval (BM25 / Hybrid / RRF / Reranker / standalone Query Rewrite·Expansion / HyDE) — Phase 2. 후속 질문의 대화 의존 해석은 Phase 1이다(§5.1)
- Local LLM Serving — Phase 3
- Knowledge Graph / GraphRAG — Phase 4
- Agent / Tool Calling / MCP — Phase 5
- Human in the Loop — Phase 5
- External Tools (Notion / Google Calendar / GitHub) — Phase 5
- Memory (Conversation / Long-term / Semantic·Episodic) — Phase 6
- Personalization — Phase 6

### Phase 1 — Baseline RAG

#### 목적

공개 학교 문서를 검색하고 근거 기반 답변과 Citation을 제공하는
측정 가능한 RAG baseline을 구축한다.

주요 범위

- Document Ingestion
- Dense Retrieval
- Grounded Answer
- Citation
- Golden Dataset / Evaluation

### Phase 2 — Advanced Retrieval

#### 목적

Phase 1에서 발견한 retrieval 실패 사례를 기반으로
검색 품질을 개선하고 최종 retrieval 전략을 결정한다.

검토 대상

- Sparse Retrieval / BM25
- Hybrid Search
- Fusion / RRF
- Reranker
- Query Rewrite / Expansion (독립 질문 대상. 후속 질문의 대화 의존 해석은 Phase 1 — §5.1)
- Multi Query / HyDE

※ 전부 도입하는 것이 목표가 아니며,
실험과 benchmark를 통해 필요한 기술만 채택한다.

### Phase 3 — Local LLM Serving

### 목적

외부 LLM API에 의존하던 생성 계층을 학교 GPU에서 직접 운영할 수 있도록
Local LLM Serving 환경을 구축하고 품질과 serving 성능을 비교한다.

검토 대상

- Open-source LLM
- Serving Engine
- Streaming
- TTFT
- Tokens/sec
- Throughput
- Concurrency
- GPU / VRAM 사용량

외부 API와 Local LLM은 동일한 평가 데이터셋을 사용하여 비교한다.

#### Phase 4 — GraphRAG

### 목적

일반 retrieval에서 해결하기 어려운 관계형·multi-hop 질문을 분석하고
Knowledge Graph가 실제로 문제를 개선하는지 검증한다.

검토 대상

- Entity Extraction
- Relation Extraction
- Knowledge Graph
- Graph Retrieval
- Vector + Graph Retrieval

GraphRAG 도입 자체가 목표가 아니라
Phase 1~2에서 남은 실패 사례에 대한 개선 효과를 검증하는 것이 목표다.

### Phase 5 — Agent / MCP / HITL

#### 목적

D-ask를 정보를 답변하는 시스템에서
외부 서비스를 조회하고 안전하게 행동할 수 있는 AI Assistant로 확장한다.

검토 대상

- Agent
- Tool Calling
- MCP
- Notion
- Google Calendar
- GitHub
- Human in the Loop
- Tool Permission
- Audit Log

Write Action은 사용자가 연결한 개인 서비스로 제한하며,
필요한 작업은 사용자 승인 후 수행한다.

### Phase 6 — Memory / Personalization

### 목적

이전 대화와 사용자 정보를 적절하게 기억하고 활용하여
사용자별 맥락을 반영하는 개인화 AI Assistant로 확장한다.

검토 대상

- Conversation Memory
- Long-term Memory
- Semantic Memory
- Episodic Memory
- User Profile
- Personalization
- Memory 저장/삭제 정책

---

# 7. Data Assumption

> 학교 Knowledge Base에는 PDF, HWP/HWPX, HTML 등 다양한 형식의 문서가 포함될 가능성이 있으며, 표·이미지·스캔 문서도 존재할 것으로 예상한다. 정확한 분포와 규모는 **Phase 1 착수 전 데이터 조사를 통해 확인한다.**
> 

이것은 **가정(assumption)**이며 아직 검증되지 않았다. Parsing/OCR/HWP 파서 등 도구 선택은 이 조사 이후에 결정한다. → **Phase 1 착수 전 반드시 검증해야 할 blocker.**

---

# 8. 데이터 모델 관련 결정

- **`visibility` 필드**를 document metadata에 둔다. Phase 1에서는 모든 문서를 `public`으로 고정한다.
- 실제 ACL filtering 로직은 구현하지 않는다. 이 필드는 **미래 ACL을 데이터 모델 수준에서 미리 선언**하는 의미다.
- (열린 질문) metadata 필드 추가 시 재인덱싱/재임베딩이 필요한지는 **Vector DB 후보 비교 시점에 확인**할 구현 특성이다. → 관련 ADR에서 다룬다.

---

# 9. 보안 요구사항

D-ask는 장기적으로 개인 데이터와 외부 서비스에 접근할 가능성이 있으므로, 시스템 설계 전반에서 **AI 모델 자체를 신뢰 경계로 사용하지 않는다.**

즉 AI 모델이 정 데이터 접근이나 행동을 요청했다는 사실 자체가 해당 작업을 허용하는 근거가 되어서는 안 된다.

다만 Phase 1에서는 공개 학교 문서만 다루며 외부 Tool과 Write Action을 제공하지 않는다. 따라서 다음 항목은 후속 Phase에서 본격적으로 다룬다.

- 사용자별 Knowledge ACL
- Tool Permission
- 외부 서비스 권한
- Write Action 승인
- Human in the Loop
- Action Audit Log

Phase 1에서는 최소한 다음을 고려한다.

- 입력값 및 요청 검증
- 인증이 필요한 기능에 대한 인증 처리
- 시스템 내부 설정 및 Secret 보호
- 문서 내용이 LLM의 행동이나 시스템 정책을 임의로 변경하지 않도록 Prompt Injection 가능성을 인지하고 설계
- 로그에 민감한 인증 정보나 Secret을 기록하지 않음

구체적인 보안 요구사항과 위협 모델은 별도 문서에서 정의한다.

---

# 10. 비기능 요구사항 (요약)

상세한 비기능 요구사항과 목표 수치는 별도의 NFR 문서에서 정의한다.

### Performance

검색 및 답변 과정의 주요 처리 시간을 측정할 수 있어야 한다. 구체적인 latency 목표는 Baseline 측정 이후 결정한다.

### Reliability

요청 처리 실패 시 오류를 명확하게 확인할 수 있어야 하며, 시스템 구성요소의 실패가 원인 분석 가능한 형태로 기록되어야 한다.

### Security

현재 Phase의 데이터 범위와 기능에 맞는 인증, 입력 검증, Secret 관리 등의 기본 보안 요구사항을 충족해야 한다.

### Scalability

현재 규모에 불필요한 복잡성을 추가하지 않되, 향후 문서와 사용자 증가 시 주요 구성요소를 확장할 수 있는 구조를 고려한다.

### Observability

주요 요청의 처리 과정과 latency, 오류를 관찰할 수 있어야 한다.

구체적인 도구와 구현 방식은 기술 설계에서 결정한다.

---

# 11. 성공 지표 (요약)

D-ask의 품질은 **Retrieval과 Generation을 별도의 축으로 측정한다.**

### Retrieval

대표 후보

- Recall@K
- MRR
- NDCG

Phase 1에서는 Recall@K를 필수 평가 대상으로 검토하며, 최종 지표 구성과 K 값은 실제 Corpus 및 Golden Dataset 분석 이후 Phase 1 Plan에서 확정한다.

### Generation

대표 후보

- Faithfulness
- Answer Relevance
- Citation Accuracy

Generation 평가는 LLM-as-judge와 일부 Human Evaluation을 결합하는 방향을 기본 후보로 하며, 구체적인 평가 방법은 Phase 1 Plan에서 정의한다.

모든 Baseline 측정은 이후 동일 조건에서 재현하고 비교할 수 있도록 데이터셋 버전, 모델 및 주요 실험 조건과 함께 기록한다.

구체적인 목표 수치는 Golden Dataset과 Baseline 구축 이후 결정한다.

---

# 12. 범위 밖 (Non-Goals)

Phase 1에서는 다음을 목표로 하지 않는다.

- Notion / Google Calendar / GitHub 등의 개인 서비스 연동
- 학교 시스템에 대한 Write Action
- 사용자별 Knowledge ACL Filtering
- Local LLM Serving
- GraphRAG
- Agent / Tool Calling / MCP
- Human in the Loop
- Long-term Memory 및 사용자 개인화
- Advanced Retrieval을 Production 구조에 모두 적용하는 것
- 문서의 완전 자동 수집 및 Incremental Indexing
- 모든 학교 문서 포맷을 Phase 1에서 반드시 지원하는 것

후속 Phase에서 Write Action을 제공하더라도 **사용자가 직접 연결하고 권한을 부여한 개인 서비스 범위로 한정**하며, 학교 시스템 자체에 대한 Write는 제품 범위에 포함하지 않는다.

---

# 13. 이 PRD에서 결정하지 않는 것

다음은 후속 기술 설계(ADR 등)에서 결정한다: Backend Framework / AI Framework / Backend↔AI 통신 프로토콜 / Streaming Protocol / Vector DB / Graph DB / Message Queue / Cache / Agent Framework / Embedding Model / Reranker / LLM / Serving Engine / Database / 배포 구조 / Observability 제품.