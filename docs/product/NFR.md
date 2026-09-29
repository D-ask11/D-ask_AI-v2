# D-ask v2 Phase 1 비기능 요구사항

## 1. 문서 목적

본 문서는 D-ask v2 Phase 1에서 요구되는 비기능 요구사항(Non-Functional Requirements, NFR)을 정의한다.

기능 명세서가 **시스템이 무엇을 제공해야 하는가**를 정의한다면, 비기능 요구사항은 **그 기능이 어떤 품질과 제약조건을 만족해야 하는가**를 정의한다.

Phase 1의 목표는 공개 학교 문서를 기반으로 동작하는 RAG Baseline을 구축하고, 검색 및 생성 품질을 객관적으로 측정할 수 있는 기반을 마련하는 것이다.

본 문서에서는 특정 프레임워크, 데이터베이스, Vector DB, LLM Serving 기술 등의 구현 기술을 고정하지 않는다. 기술 선택은 이후 아키텍처 설계, Benchmark, PoC 및 ADR을 통해 결정한다.

---

# 2. 범위

Phase 1의 비기능 요구사항은 다음 영역을 대상으로 한다.

- 성능
- 신뢰성
- AI 품질
- 보안
- 데이터 무결성
- 관측 가능성
- 유지보수성
- 확장성
- 재현성
- 테스트 가능성
- 사용성

Phase 1 범위 밖의 기능에 대한 요구사항은 후속 Phase에서 별도로 정의한다.

특히 다음 항목은 Phase 1 범위에 포함하지 않는다.

- 인증 시스템 구현
- 사용자 파일 첨부 Q&A
- 문서 변경 자동 감지
- Incremental Indexing
- 자동 Re-indexing
- 문서 삭제 전파
- 비공개 Source에 대한 실제 권한 기반 Retrieval Filtering

---

# 3. 정량 기준 수립 원칙

Phase 1에서는 구현 전에 근거 없는 성능 및 품질 목표값을 임의로 설정하지 않는다.

초기 비기능 요구사항은 **측정 가능성 및 평가 가능성 확보**를 우선 요구한다.

정량 기준은 다음 절차를 통해 확정한다.

```
측정 환경 구축
    ↓
Golden Dataset 구축
    ↓
Baseline 실행
    ↓
성능 및 품질 수치 확보
    ↓
결과 분석
    ↓
목표값 결정
    ↓
NFR 정량 Acceptance Criteria 개정
```

따라서 본 문서에서 목표값이 명시되지 않은 항목은 요구사항이 없는 것이 아니라, **Baseline Benchmark 이후 정량 기준을 확정하기 위한 상태**를 의미한다.

Baseline 측정 이후 확정된 기준은 본 NFR, Evaluation Specification 또는 관련 ADR에 기록한다.

---

# 4. 성능 요구사항

## NFR-P01. 일반 API 응답 성능

LLM 추론 및 외부 AI 모델 호출을 제외한 일반 API 요청은 정상적인 운영 환경에서 처리 시간을 측정할 수 있어야 한다.

### 측정 대상

- 요청 검증
- Conversation 조회
- Message 저장
- 문서 Metadata 조회
- 기타 일반 Backend API

### Acceptance Criteria

- 일반 API의 서버 처리 시간을 측정할 수 있어야 한다.
- 평균 응답 시간과 상위 지연 구간을 기록할 수 있어야 한다.
- Baseline Benchmark를 실제 수행하고 결과값을 기록해야 한다.
- 측정 결과는 Benchmark 문서에 기록한다.

구체적인 목표 latency는 Baseline Benchmark 이후 확정한다.

---

## NFR-P02. RAG Pipeline Latency 측정

RAG 요청은 전체 응답 시간뿐 아니라 주요 처리 단계의 latency를 개별 측정할 수 있어야 한다.

최소 측정 대상은 다음과 같다.

```
Question
   ↓
Query Processing
   ↓
Retrieval
   ↓
Evidence Sufficiency
   ↓
Context Construction
   ↓
Generation
   ↓
Response
```

### 기록 대상

- Retrieval Latency
- Evidence Sufficiency 판단 시간
- Context 구성 시간
- LLM Generation 시간
- 전체 요청 처리 시간

### Acceptance Criteria

- 하나의 RAG 요청에 대해 주요 Pipeline 단계의 처리 시간을 구분하여 확인할 수 있어야 한다.
- Baseline 환경에서 실제 latency 측정을 수행하고 결과를 기록해야 한다.

수집 및 저장에 관한 세부 요구사항은 NFR-O03을 따른다.

---

## NFR-P03. 동시 요청 처리

시스템은 단일 사용자 요청만을 전제로 설계해서는 안 된다.

여러 요청이 동시에 발생하는 환경에서 시스템 동작 및 latency 변화를 검증할 수 있어야 한다.

### Acceptance Criteria

- 정의된 동시 요청 테스트 환경에서 기능 오류 여부를 확인할 수 있어야 한다.
- 동시 요청 수 증가에 따른 latency 변화를 측정할 수 있어야 한다.
- Baseline 동시 요청 테스트를 수행하고 결과를 기록해야 한다.
- 실제 허용 가능한 동시 요청 수준은 Benchmark 이후 결정한다.

---

# 5. AI 품질 요구사항

## NFR-AI01. 근거 기반 답변

학교 문서에 근거하여 답변하는 질문에서는 최종 답변의 주요 내용이 검색된 Evidence에 의해 뒷받침되어야 한다.

LLM은 검색된 Evidence에 존재하지 않는 사실을 임의로 확정하여 답변해서는 안 된다.

### Acceptance Criteria

Golden Dataset을 이용하여 최소 다음 Generation 품질을 평가할 수 있어야 한다.

- Faithfulness / Groundedness
- Answer Relevance
- Hallucination 관련 평가

Phase 1에서 사용할 최종 지표, 평가 방식 및 목표값은 Evaluation Specification에서 정의한다.

Baseline 평가를 실제 수행하고 결과값을 기록해야 한다.

---

## NFR-AI02. Retrieval 품질 측정

Retrieval 성능은 Generation 성능과 분리하여 측정할 수 있어야 한다.

### 측정 후보

- Recall@k
- Precision@k
- Context Recall
- Context Precision
- MRR
- NDCG

Phase 1에서 실제 사용할 지표는 Evaluation Specification에서 결정한다.

### Acceptance Criteria

- Golden Dataset의 각 질문에 대해 정답 근거 문서 또는 Chunk가 검색 결과에 포함되었는지 평가할 수 있어야 한다.
- Retrieval Baseline 평가를 실제 수행하고 결과값을 기록해야 한다.
- Retrieval 실패 사례를 식별할 수 있어야 한다.

---

## NFR-AI03. 근거 부족 처리

검색 결과가 질문에 답하기에 충분하지 않은 경우 시스템은 근거가 없는 내용을 확정적인 사실처럼 생성해서는 안 된다.

### Acceptance Criteria

Evidence Sufficiency 단계에서 근거 부족으로 판단된 경우 시스템은 다음 중 정의된 제한 응답 정책에 따라 처리해야 한다.

- 제한된 형태의 응답 반환
- 답변할 근거가 부족함을 사용자에게 전달

근거 부족 상황에서는 검색 Evidence와 연결되지 않은 Citation을 생성해서는 안 된다.

Golden Dataset에는 근거 부족 상황을 검증할 수 있는 평가 Case가 포함되어야 한다.

---

## NFR-AI04. Citation 정확성

사용자에게 제공되는 Citation은 실제 답변 생성에 사용된 원본 Evidence와 추적 가능해야 한다.

### Citation에서 추적 가능한 정보

- Source
- Document
- Chunk
- Page 또는 원문 위치 정보(지원 가능한 경우)

### Acceptance Criteria

- Citation을 통해 실제 원본 Evidence까지 역추적할 수 있어야 한다.
- 존재하지 않는 문서를 Citation으로 표시해서는 안 된다.
- 검색 또는 Context 구성 과정에서 사용되지 않은 Evidence를 답변 근거인 것처럼 표시해서는 안 된다.
- Golden Dataset 또는 별도 Citation 평가 Case를 이용하여 Citation 정확성을 검증할 수 있어야 한다.

---

# 6. 신뢰성 요구사항

## NFR-R01. 장애 격리

RAG Pipeline의 일부 구성 요소에서 장애가 발생했을 때 전체 시스템이 비정상 종료되어서는 안 된다.

예:

- Retrieval 실패
- Embedding 실패
- LLM 요청 실패
- 외부 모델 API 장애
- Database 연결 오류

### Acceptance Criteria

- 시스템은 장애를 감지해야 한다.
- 사용자 요청은 정의된 오류 응답으로 종료되어야 한다.
- 오류 발생 Component와 원인을 로그를 통해 추적할 수 있어야 한다.
- 주요 장애 유형에 대한 실패 Case를 테스트할 수 있어야 한다.

---

## NFR-R02. Timeout

외부 시스템 또는 AI 모델의 무한 대기로 인해 하나의 요청이 시스템 자원을 계속 점유해서는 안 된다.

### Acceptance Criteria

- 외부 의존성을 호출하는 작업에는 Timeout 정책을 적용할 수 있어야 한다.
- Timeout 발생 시 요청은 정의된 실패 상태로 종료되어야 한다.
- Timeout 발생 사실을 추적할 수 있어야 한다.

구체적인 Timeout 값은 Benchmark 및 실제 호출 특성을 바탕으로 결정한다.

---

## NFR-R03. Retry 안전성

재시도 가능한 작업과 재시도하면 안 되는 작업을 구분해야 한다.

동일 요청이 재전송되더라도 데이터가 의도치 않게 중복 생성되는 상황을 방지할 수 있어야 한다.

### Acceptance Criteria

- 재시도 대상 작업과 비대상 작업을 구분할 수 있어야 한다.
- 재시도로 인해 동일 데이터가 의도치 않게 중복 생성되는 주요 Case를 테스트할 수 있어야 한다.

구체적인 Retry 및 Idempotency 전략은 아키텍처 설계 단계에서 결정한다.

**Chat 질문 요청 — 결정됨 (2026-09-29).** 질문 요청(`POST /api/v1/chat`)은 client가 만든 `turn_id`로 식별되는 논리 요청이며, 같은 `turn_id`의 재전송은 질문 · 답변 · AI 실행을 중복시키지 않는다. 계약은 `api-specification.md` §4.3.1, 구조는 System-Architecture §33 Logical Turn이 소유한다. 이 요구사항의 기준은 바뀌지 않았다 — Chat도 이 기준을 그대로 따른다.

재시도 대상 구분(첫 번째 AC)은 `api-specification.md` §4.3.1 · §7.2가 기술한다. 나머지 endpoint의 재시도 성질과 알려진 공백(`POST /api/v1/conversations`)은 `api-specification.md` §9 / §10 A12에 기록한다.

---

# 7. 보안 요구사항

## NFR-S01. 입력 검증

사용자가 전달하는 모든 외부 입력은 신뢰하지 않는 것을 기본 원칙으로 한다.

### 검증 대상 예시

- Query
- Conversation ID
- Document ID
- API Parameter

### Acceptance Criteria

잘못된 형식 또는 허용 범위를 벗어난 입력은 핵심 처리 Pipeline에 진입하기 전에 거부되어야 한다.

---

## NFR-S02. Conversation Ownership

Phase 1에서는 Conversation에 `owner_id`를 연결하여 사용자별 Conversation을 **논리적으로 격리**한다.

단, Phase 1에서는 인증 시스템을 구현하지 않으므로 `owner_id` 자체의 신뢰성을 인증을 통해 보장하지 않는다.

따라서 Phase 1의 Conversation Ownership은 완전한 보안 경계를 의미하지 않는다.

### Acceptance Criteria

- Conversation과 `owner_id`의 관계를 유지할 수 있어야 한다.
- 요청에서 사용되는 사용자 식별 정보와 Conversation의 `owner_id`가 일치하지 않는 경우 접근을 거부할 수 있어야 한다.
- 인증되지 않은 사용자 식별 정보 자체의 위·변조 방지는 Phase 1 Acceptance Criteria에 포함하지 않는다.

실제 인증 기반 접근 제어는 인증 기능이 도입되는 후속 Phase에서 정의한다.

---

## NFR-S03. Source 접근 경계

Phase 1에서 사용하는 Knowledge Source는 공개 학교 문서를 대상으로 한다.

따라서 Phase 1에서는 사용자별 비공개 Source에 대한 실제 권한 기반 Retrieval Filtering을 구현하지 않는다.

다만 향후 비공개 Source와 RBAC를 추가할 수 있도록 Source의 식별 및 공개 범위를 표현할 수 있는 구조를 고려한다.

### Acceptance Criteria

- Phase 1에서 등록되는 Source의 공개 범위를 식별할 수 있어야 한다.
- Phase 1의 모든 Retrieval 대상이 공개 Source라는 전제를 명시적으로 유지해야 한다.

비공개 Source에 대한 실제 권한 필터링은 후속 Phase에서 정의한다.

---

## NFR-S04. Secret 관리

API Key, Database Credential 등 Secret 값은 소스 코드 또는 Git Repository에 직접 포함해서는 안 된다.

Secret은 실행 환경과 코드에서 분리하여 관리되어야 한다.

### Acceptance Criteria

- Secret이 Repository에 평문으로 포함되어서는 안 된다.
- Secret 값을 애플리케이션 코드 수정 없이 실행 환경에서 변경할 수 있어야 한다.

---

## NFR-S05. 로그 민감정보 보호

로그에는 인증 토큰, API Key, Database Credential 등 Secret 또는 민감한 인증 정보를 평문으로 기록해서는 안 된다.

Phase 1에서 사용자 입력 전체를 로그에 저장하는 경우에는 목적과 저장 범위를 명확하게 정의해야 한다.

---

# 8. 데이터 무결성 요구사항

## NFR-D01. Source Traceability

본 요구사항은 기능 명세의 **FR-C01 Source Traceability**를 데이터 무결성 관점에서 재확인한다.

검색에 사용되는 모든 Chunk는 원본 문서까지 추적할 수 있어야 한다.

최소 다음 식별 정보를 유지해야 한다.

- `document_id`
- `chunk_id`
- `source`
- 원본 위치 정보

문서 처리 방식에 따라 추가 Metadata를 저장할 수 있다.

### Acceptance Criteria

검색 결과로 반환된 Chunk에서 해당 Chunk를 생성한 원본 Source까지 역추적할 수 있어야 한다.

---

## NFR-D02. 데이터 중복 방지

동일한 문서 또는 동일 버전의 문서가 반복 등록되어 불필요한 Chunk와 Embedding이 중복 생성되는 상황을 감지하거나 방지할 수 있어야 한다.

### Acceptance Criteria

- 동일 문서의 반복 등록에 대한 처리 정책이 정의되어 있어야 한다.
- 정의된 정책에 따라 불필요한 중복 Index 생성 여부를 검증할 수 있어야 한다.

### Phase 1 제외 사항

다음 기능은 본 요구사항에 포함하지 않는다.

- 문서 변경 자동 감지
- 문서 Version 자동 관리
- Incremental Indexing
- 자동 Re-indexing
- Delete Propagation

해당 기능은 후속 Phase에서 별도로 정의한다.

---

# 9. 관측 가능성 요구사항

## NFR-O01. 요청 추적

하나의 사용자 요청이 시스템 내부의 여러 단계에서 처리되더라도 동일 요청임을 추적할 수 있어야 한다.

예:

```
User Request
     ↓
Backend
     ↓
Retrieval
     ↓
LLM
     ↓
Response
```

### Acceptance Criteria

각 처리 단계의 로그 또는 Trace를 하나의 요청 단위로 연결할 수 있어야 한다.

구체적인 Request ID 또는 Trace ID 전달 방식은 아키텍처 설계 단계에서 결정한다.

---

## NFR-O02. 오류 기록

시스템 오류 발생 시 최소 다음 정보를 확인할 수 있어야 한다.

- 오류 발생 시각
- 요청 식별 정보
- 오류 발생 Component
- 오류 종류
- 처리 결과

Secret과 민감한 인증 정보는 기록하지 않는다.

---

## NFR-O03. AI Pipeline Metrics

NFR-P02에서 정의한 RAG Pipeline 성능을 관측할 수 있도록 최소 다음 지표를 수집할 수 있는 구조를 가져야 한다.

- Retrieval Latency
- Evidence Sufficiency Latency
- Generation Latency
- 전체 RAG Latency
- 검색 결과 수
- 사용된 Context 크기
- LLM 입력/출력 Token 수(측정 가능한 경우)
- 실패 요청 수

### Acceptance Criteria

Baseline 실행 시 위 지표 중 해당 환경에서 측정 가능한 지표를 실제로 수집하고 결과를 확인할 수 있어야 한다.

세부 Observability 기술은 본 문서에서 지정하지 않는다.

---

# 10. 유지보수성 요구사항

## NFR-M01. Component 책임 분리

Retrieval, Generation, Document Processing 등의 핵심 AI 기능은 서로 지나치게 강하게 결합되어서는 안 된다.

각 구성 요소를 독립적으로 변경하거나 실험할 수 있는 구조를 지향한다.

예를 들어 Retrieval 방식 변경을 위해 사용자 API 전체를 재작성해야 하는 구조는 피해야 한다.

구체적인 Component 경계는 시스템 아키텍처 설계 단계에서 결정한다.

---

## NFR-M02. 설정과 코드 분리

다음과 같은 실험 가능한 값은 가능한 한 애플리케이션 로직에 직접 고정하지 않는다.

- Chunk Size
- Chunk Overlap
- Retrieval Top-k
- Prompt Version
- Embedding Model
- Generation Model
- 기타 Evaluation 관련 설정

### Acceptance Criteria

- 주요 실험 Parameter를 코드 수정 없이 변경할 수 있는 구조를 가져야 한다.
- Benchmark 결과에서 사용된 설정값을 식별할 수 있어야 한다.
- 설정 변경 이력을 추적할 수 있어야 한다.

---

## NFR-M03. 기술 교체 가능성

Phase 1에서는 특정 LLM Provider, Vector Database, Embedding Model 등의 구현 기술에 전체 시스템이 불필요하게 강하게 종속되지 않도록 설계한다.

단, 기술 교체 가능성만을 목적으로 실제 필요성이 없는 추상화 계층을 추가하지 않는다.

### Acceptance Criteria

실제 교체 또는 비교 실험 가능성이 있는 구성 요소의 경계를 아키텍처 문서에서 식별할 수 있어야 한다.

---

# 11. 확장성 요구사항

## NFR-SC01. Knowledge Source 확장

Phase 1에서 사용하는 공개 학교 문서 외에도 향후 새로운 Source를 추가할 수 있는 구조를 고려해야 한다.

향후 후보:

- Notion
- Google Calendar
- GitHub
- 사용자 파일
- 기타 학교 데이터

새로운 Source 추가가 전체 Retrieval Pipeline의 재작성으로 이어지지 않도록 한다.

본 요구사항은 향후 확장을 위한 구조적 고려사항이며, 위 Source를 Phase 1에서 구현해야 한다는 의미는 아니다.

---

## NFR-SC02. Retrieval Pipeline 확장

Phase 1 Baseline Retrieval 이후 다음 기능을 추가하거나 비교할 수 있는 구조를 고려해야 한다.

- Sparse Retrieval
- Dense Retrieval
- Hybrid Search
- RRF
- Reranker
- Query Rewriting
- Graph Retrieval

위 기능을 Phase 1에서 모두 구현해야 한다는 의미는 아니다.

---

## NFR-SC03. Model 변경 가능성

평가 목적에 따라 Generation Model 및 Embedding Model을 교체하여 동일 Dataset에서 결과를 비교할 수 있어야 한다.

### Acceptance Criteria

Benchmark 결과에서 사용된 Model과 Version을 식별할 수 있어야 하며, Model 변경 후 동일한 평가 절차를 다시 수행할 수 있어야 한다.

---

# 12. 재현성 요구사항

## NFR-RE01. 실험 구성 기록

RAG 실험 결과에는 최소 다음 정보를 함께 기록해야 한다.

- Dataset Version
- Document Corpus Version
- Chunking Strategy
- Chunk 관련 Parameter
- Embedding Model 및 Version
- Retrieval 방식
- Top-k
- Prompt Version
- Generation Model 및 Version
- Evaluation 방식

### Acceptance Criteria

동일한 Corpus, Dataset 및 설정을 이용하여 동일 평가 절차를 다시 수행할 수 있을 정도의 정보를 보존해야 한다.

---

## NFR-RE02. Golden Dataset Versioning

Golden Dataset은 변경 이력을 관리해야 한다.

### Acceptance Criteria

- 평가 결과에서 사용한 Golden Dataset Version을 식별할 수 있어야 한다.
- Golden Dataset 변경 전후의 평가 결과를 구분할 수 있어야 한다.

---

# 13. 테스트 가능성 요구사항

## NFR-T01. Component 단위 검증

다음 기능은 가능한 한 개별적으로 테스트할 수 있어야 한다.

- Document Parsing
- Chunking
- Retrieval
- Evidence Sufficiency
- Citation Mapping
- Generation
- Conversation Ownership

### Acceptance Criteria

각 핵심 Component의 입력과 출력을 다른 Pipeline 단계와 독립적으로 검증할 수 있는 테스트 구조를 제공해야 한다.

---

## NFR-T02. RAG End-to-End 검증

사용자 질문부터 최종 답변과 Citation 생성까지 전체 RAG Pipeline을 반복 가능한 방식으로 검증할 수 있어야 한다.

### Acceptance Criteria

Golden Dataset 또는 정의된 테스트 Dataset을 이용하여 동일한 End-to-End 평가 절차를 반복 실행할 수 있어야 한다.

---

## NFR-T03. 회귀 평가

Retrieval 방식, Prompt, Model 또는 Chunking 설정을 변경한 경우 기존 Golden Dataset을 다시 평가하여 기존 Baseline 대비 품질 변화를 확인할 수 있어야 한다.

### Acceptance Criteria

변경 전과 변경 후의 평가 결과를 동일 지표 기준으로 비교할 수 있어야 한다.

---

# 14. 사용성 요구사항

## NFR-U01. 응답 상태 표현

사용자가 요청을 보낸 후 시스템이 처리 중인지, 실패했는지, 정상적으로 완료되었는지 구분할 수 있어야 한다.

---

## NFR-U02. 근거 확인 가능성

사용자는 AI 답변과 함께 제공된 Citation을 통해 해당 답변의 근거를 확인할 수 있어야 한다.

---

## NFR-U03. 오류 메시지

시스템 내부 구현 세부사항이나 Stack Trace를 사용자에게 그대로 노출하지 않는다.

사용자가 요청 실패 여부와 필요한 다음 행동을 판단할 수 있는 수준의 오류 메시지를 제공한다.

---

# 15. Phase 1에서 의도적으로 확정하지 않는 사항

본 NFR에서는 다음 항목의 구체적인 기술을 고정하지 않는다.

- Backend ↔ AI Service 통신 방식
- Streaming 방식
- Vector Database
- Embedding Model
- LLM Provider / Model
- Queue / Worker 기술
- Observability Stack
- Deployment 방식
- Chunking Algorithm
- Evaluation Framework

Backend Framework는 2026-09-17에 FastAPI로 확정되었다. 결정과 근거는 System Architecture §42.1이 소유하며 본 문서는 이를 참조만 한다.

각 항목은 요구사항과 제약조건을 기반으로 후보를 비교하고, 필요한 경우 Benchmark 또는 PoC를 수행한 뒤 ADR을 통해 결정한다.

---

# 16. NFR 관점 완료 조건

Phase 1의 비기능 요구사항은 최소 다음 조건을 만족해야 한다.

1. RAG Pipeline의 주요 단계에 대한 latency를 측정할 수 있다.
2. Citation을 원본 Source까지 추적할 수 있다.
3. Dataset, Corpus, Chunking, Model, Prompt, Retrieval 설정 등 주요 실험 조건을 기록할 수 있다.
4. 동일 조건에서 평가 절차를 재현할 수 있다.
5. 주요 오류와 사용자 요청 흐름을 추적할 수 있다.
6. `owner_id` 기반 Conversation 논리적 격리를 검증할 수 있다.

Phase 1 전체 완료 여부는 `Phase 1 Plan`의 Exit Criteria를 따른다.

Golden Dataset 구축
Baseline 실제 수행
Retrieval/Generation 실제 수치 확보
근거 부족 Case 검증
실패 사례 분류
LLM-as-a-Judge 신뢰성 확인
후속 정량 목표 정의