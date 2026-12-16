# CLAUDE.md — D-ask v2 프로젝트 컨텍스트

> 이 파일의 목적: 새 세션(또는 다른 AI)이 D-ask v2 Phase 1의 **결정 상태를 재도출 없이 복원**하기 위한 컨텍스트.
> 원칙: single-source-of-truth. 각 spec 본문은 해당 owner 문서가 소유하며, 이 파일은 **결정·근거·현재 상태·열린 항목·소유권 포인터**만 기록한다. spec 전문을 여기 복제하지 않는다.

---

## Current Milestone — M3 Measured Dense RAG: COMPLETE (2026-09-26)

**Done (재설계하지 말 것):**
- M1 Evaluation Ready — 아래 "M1 완료 항목" 참조
- M2 service baseline — `docs/m2-service-baseline.md`
- Stage 1 / 2 / 3 benchmark, Run Manifest 15개 (RM1~RM12 통과)
- retrieval latency / resource 측정 — ADR-001 §4.4
- **ADR-001 Embedding: `Accepted`** — `kakaocorp/kanana-nano-2.1b-embedding` @ `32c1bcca1456e32614f23095f8489f2b2a6153f3`. 범위는 Golden v1 / pilot corpus / RTX 4090 reference profile로 한정된다(ADR-001 §6.3).
- **ADR-002 Chunking: C0 (800 / overlap 0) `Accepted`**
- Dense baseline 구성: P0 / C0 / S0 / Kanana

**아직 확정 아님 — 확정된 것처럼 쓰지 말 것:**
- ADR-002 **Parser**: `Proposed` (P0는 대안과 비교된 적이 없다)
- ADR-003 **Search Store**: `Proposed` (S0는 benchmark control일 뿐 store 채택이 아니다)
- **Phase 1 전체는 COMPLETE가 아니다.** generation 평가(Faithfulness/Groundedness, LLM-as-a-Judge 신뢰성)가 남아 있고, LLM Provider는 Open Decision이다. "Phase 1 Plan" exit criteria 문서도 없다.
- Phase 3 Local LLM + embedding GPU co-location feasibility는 검증하지 않았다 (ADR-001 §9 T8).

**M1 완료 항목 (2026-09-12 기록):**
- pilot corpus 7 docs (raw 7 / manifest 7) + corpus validation 통과
- Retrieval Benchmark Plan (DRAFT v0.1) — stage 구조, metric, evaluability
- Run Manifest Spec (DRAFT v0.1) — 실행 기록 계약, RM1~RM12
- Stage 1 protocol (plan §6.1)
- Stage 1 deterministic sample artifact
- Golden v1 canonical dataset **15 items**, validation PASS, `canonical_valid=true`
- `question_type` taxonomy — **RESOLVED**
- Golden JSON Schema (Draft 2020-12) — **RESOLVED**
- schema validation **PASS** + semantic validation **PASS**

---

## 0. 작업 방식 (반드시 지킬 것 — "전자" 모드)

- 기술/아키텍처 질문에 **정답 하나를 바로 주지 않는다.** 후보를 펼치고 각각의 (해결하는 문제 / 내부 동작 / 장점·단점 / trade-off / D-ask 요구사항과의 관계 / 언제 선택·피함 / 검증할 PoC·Benchmark)을 설명한다. **최종 결정은 사용자(하원)가 내린다.** 추천 요청 시 비교 근거와 함께 추천.
- 사용자 판단이 기술적으로 틀리면 **동의하지 말고 이유를 지적**한다.
- 진행 순서: 문제 정의 → 요구사항 → 후보 조사 → trade-off 비교 → PoC/Benchmark → 선택 → ADR. 기술은 "요구 capability가 드러난 뒤" 고른다. 근거 없이 기술 이름부터 박지 않는다.
- 문서 작업은 **골격/스캐폴드를 주고 사용자가 채우게** 한다. 통째로 대신 쓰지 않는다. **단, 이미 확정된 내용의 기계적 반영(예: 이 CLAUDE.md, spec에 합의 델타 반영)은 예외적으로 대신 써도 됨.**
- 다른 AI 도구에 병렬로 물어본 답이 이 프로젝트에서 확정한 결정과 어긋나면 지적한다.
- 검수할 때 "델타가 들어갔나"만 보지 말고 **"델타가 기존 조항·필드와 부딪히나"**까지 본다. 반대로, 실제로 닫힌 것을 억지로 새 이슈로 만들지 않는다.
- 언어: 한국어 + 영어 기술용어 (프로젝트 문서 register와 동일).

## 0.1 프로젝트 정체

- 대덕소프트웨어마이스터고 2학년, **혼자 개발하는 개인 프로젝트.** 학교 문서 기반 RAG를 개인화 AI Assistant로 확장.
- 목적 2개: (1) 실제 서비스, (2) 하나의 시스템을 요구사항부터 설계·구현·평가·운영까지 깊게 이해·설명하는 학습/포트폴리오.
- 진로: Backend + AI/LLMOps.
- 문서 위치: Notion(D-ask v2 page) + GitHub(D-ask11/D-ask_AI-v2).

---

## 1. 확정된 아키텍처 (v1)

- **로드맵:** Phase 1 Baseline RAG → 2 Advanced Retrieval → 3 Local LLM Serving → 4 GraphRAG → 5 Agent/MCP/HITL → 6 Memory/Personalization. 횡단: Evaluation/Benchmark/Observability/Security/ADR. 각 Phase는 이전 Phase 실패 사례에서 출발, Exit Criteria 충족 후 진행.
- **Phase 1 성격:** 학생 배포 MVP 아님. 혼자/소수가 검증하는 **측정 가능한 RAG Engineering Baseline.** 공개 학교 문서만.
- **아키텍처 스타일:** Modular Monolith. 하나의 프로세스/배포 단위, **Backend↔AI 네트워크 통신 없음**, 모듈 간 함수 호출. → **Phase 1에서 REST/gRPC/WebSocket 비교는 결정 대상 자체가 아님.** 서비스 분리는 Phase 3에서 실제 trigger 발생 시 별도 ADR.
- **모듈:** application / conversation / knowledge / ai(retrieval·generation·evaluation·ports) / infrastructure / composition_root. 모듈 경계 기준 = "이 코드가 어떤 이유로 변경되는가". 코드 의존은 바깥→안(DIP).
- **주요 계약:**
  - EmbeddingPort는 ai가 소유, knowledge가 주입받아 사용 (인덱싱·검색이 호환 retrieval space 공유).
  - AIExecutionResult = QueryContext + RetrievalResult + EvidenceDecision + ResponseResult (단계별 결과의 합).
  - `original_query`는 `contextualized_query`로 덮어쓰지 않음. `effective_retrieval_query = contextualized_query ?? original_query`.
  - Evidence Sufficiency는 생성과 분리된 관측 가능한 단계. `INSUFFICIENT_EVIDENCE`는 정상 도메인 결과(예외 아님). **시스템 실패는 AIExecutionResult를 만들지 않는다.**
  - Citation은 현재 execution의 evidence만 참조. 내부 정규화 / 외부·로그 비정규화.
  - User Message는 AI 실행 이전 저장, Assistant Message는 정상 AIExecutionResult 존재 시에만 저장.
- **기술 선정 순서 (아키텍처 §41):** 1) Embedding + Search Store, 2) Parsing/Chunking, 3) LLM Provider, 4) Evaluation Framework, 5) RDB, 6) Backend Framework, 7) Observability. RAG capability 우선, framework는 그릇이라 뒤로. **1~3은 독립 결정 아님 — Embedding↕Search Store↕Chunking은 조합 단위 비교.**

---

## 2. 데이터 경로 결정 (structured vs document)

Phase 1 RAG는 **문서만** 대상. 라우터/intent classifier가 Phase 1에 없으므로(Agent/routing은 Phase 5), structured lookup 경로는 Phase 1에 "살아있는 두 번째 경로"가 아니라 scope 밖.

```
Phase 1 Document RAG:
  공지사항 / 가정통신문 / 전형요강 / 교육과정 / 규정·가이드 / 각종 안내 PDF
  + 연간 학사일정 PDF  ← RAG에 포함 (F-004 명시, PRD 대표 예시 다수)

Phase 1 제외 (미래 structured lookup, 라우터 생길 때):
  급식 JSON / 시간표 JSON / NEIS 학사일정 JSON
```

**중요 구분:** 연간 학사일정 **PDF**(문서, RAG 포함) ≠ NEIS 학사일정 **JSON 피드**(structured, 제외). 같은 데이터로 취급 금지.

---

## 3. 문서 소유권 구조 (single source of truth)

```
docs/evaluation/
├─ golden-dataset-spec.md      # ground-truth semantics — "정답이 무엇인가"
├─ corpus-manifest-spec.md     # corpus metadata contract — "문서가 무엇인가"
├─ retrieval-benchmark-plan.md # 측정 protocol — "후보를 어떻게 비교하는가" (DRAFT v0.1, 작성됨)
└─ run-manifest-spec.md        # 실행 기록 계약 — "이 run에서 실제로 무엇을 썼는가" (DRAFT v0.1, 작성됨)

docs/adr/
├─ ADR-001-embedding-model.md  # 결정 — Embedding Model 단독 (Accepted, Kanana)
├─ ADR-002-parser-chunking.md  # 결정 — Chunking C0 Accepted / Parser Proposed
└─ ADR-003-search-store.md     # 결정 — Search Store (Proposed)

evaluation/corpus/{corpus_version}/   # 실데이터
├─ corpus-scope.yaml / manifest.jsonl / raw/   # raw/는 git-ignored (로컬 보존)
evaluation/schemas/golden-dataset-v1.schema.json  # Golden JSON Schema (Draft 2020-12, 작성됨)
evaluation/datasets/                  # canonical golden-v1.jsonl + candidate provenance + review 기록
evaluation/manifests/                 # Stage 1~3 Run Manifest 15개
evaluation/results/                   # Stage 1~3 result artifact, retrieval-latency-* 운영 측정 artifact

scripts/corpus_tools.py / scripts/golden_tools.py   # validator
tests/                                              # corpus/golden/schema 테스트
```

**의존 방향 (역참조 없음):** golden-dataset-spec → retrieval-benchmark-plan → run-manifest-spec → ADR-001. ADR-003은 이 사슬 밖 — store는 품질 driver가 아니라 benchmark 출력을 근거로 쓰지 않는다.

핵심 소유권 분리:
- `sufficient(retrieved_document_ids)` **K-free predicate** = golden-dataset-spec owner. `Sufficiency@K`(K 주입) = benchmark-plan owner. → 두 문서가 사이클 안 만들도록 정의/파라미터 분리.
- P0/C0/S0(baseline parser/chunking/search store) 존재·역할 = benchmark-plan. **실제 값 = run-manifest-spec owner** (NFR-RE01 재현성).
- corpus-level temporal identifiability = corpus-manifest-spec. hard-negative 라벨 정당화 = golden-dataset-spec V6-A. (layer 분리 → 순환 회피)
- `docs/evaluation/` = 계약·방법. `evaluation/` = 입력·실행·결과.

---

## 4. golden-dataset-spec v1 — 결정과 근거 (**CLOSED**, Notion+disk 확정)

전문은 `golden-dataset-spec.md` 소유. 아래는 결정·근거 요약.

### 4.1 Anchor 선택: C (document/page/quote), B(char span)로 미룸
- 후보 A(chunk-anchored)=chunking/parsing 바뀌면 라벨 전량 폐기 → NFR-T03 회귀평가와 충돌, 실격.
- 후보 B(char span)=chunking 독립이나 **parsing 종속**. parser 미정(ADR-002)인데 B 쓰면 dataset이 특정 parser output에 묶임 → 역전.
- **채택 C**: document_id canonical, page/quote conditional. chunk 매핑은 benchmark 실행 시 quote→chunk 파생. **C→B는 배타 선택 아니라 시퀀스** (parser 확정 후 v2에서 span 추가).

### 4.2 evidence_groups = minimal sufficient set
- group 내부 = implicit AND (conjunctive). groups 간 = OR (disjunctive alternatives). `answerable ⟺ ∃g: g ⊆ retrieved`.
- **group mode 필드 삭제:** `{A,B} ANY`는 `{A},{B}` 두 group과 동치이고 minimality invariant와 모순. 대안 출처는 항상 별도 group으로 분리.

### 4.3 Sufficiency@K vs Document Recall@K 분리
- flat union recall은 disjunctive에서 성공을 실패로 채점(C 하나로 충분한데 1/3). 우리 corpus는 연도별 유사문서 많아 흔한 케이스.
- **Sufficiency@K**(binary, group-aware, product-fit) = "top-K가 어떤 group 하나를 완전 포함". EvidenceDecision과 loop 닫음.
- **Document Recall@K**(graded, discriminator) = single-group에서 clean, multi-group에선 aggregate KPI에서 제외.
- best-group Recall@K는 안 만듦(Sufficiency@K의 억지 연속형).

### 4.4 partial_evidence_items (별도 슬롯)
- 관련 있으나 어떤 sufficient set도 완성 못 함. `partial → ¬answerable`은 **파생 안 함** (answerable item에도 partial 공존 가능: `G1={C}, partial=[A]`).
- `answerable = evidence_groups ≠ ∅` (파생, 저장 안 함).

### 4.5 difficulty 제거
- difficulty 등급은 **관측이 아니라 가중치 가설** → 벤치마크 **출력**이지 dataset 입력 아님. v1에서 제거.
- factor별 group-by가 canonical 분석 축(HARD 평균은 정보 버림). challenge_features/lexical_overlap_score는 loader 파생 view, dataset 저장 안 함.

### 4.6 Temporal 2결 분리
- `query_temporal_resolution`(수동, query-side): "다음 주/올해" 상대시간 해소 필요. corpus 아닌 질문 발화에만 있어 파생 불가.
- `temporal_confusion`(파생): `∃ hard_negative.temporal_conflict`. corpus-side 연도별 유사문서 구별.

### 4.7 hard_negatives + reason enum 기각
- `hard_negative` = 관련 높으나 target scope에서 evidence로 **안전하게 채택 불가**. 판단 기준: "맞는 문장 하나라도 있냐"가 아니라 "이 문서를 evidence로 안전하게 채택 가능한가".
- **partial vs hard_negative tiebreak: 애매하면 hard_negative 우선** (scope mismatch = 다른 학년도/개정판/학과/대상학년/전형).
- **reason enum(SEMANTIC/ENTITY) 기각:** 검증 앵커 없는 주관 → difficulty 쫓아낸 논리와 동일. 검증 가능한 `temporal_conflict`(bool)만 구조화.
- `scope_mismatch_note`: `temporal_conflict=false`일 때 **조건부 required** (non-temporal hard_neg 근거 필수). 작성 규칙: query↔document mismatch만 최소 기록, 문서 요약 금지.

### 4.8 evidence_form + anchor 규칙
- `evidence_form`: PROSE / TABLE / LIST.
- PROSE/LIST: quote **REQUIRED**. TABLE: quote **OPTIONAL** + semantic_note **REQUIRED** (parser table serialization 선가정 금지 → ADR-002 순서 보호).
- anchor tier: document_id canonical(REQUIRED) / page(conditional, paginated source only) / quote(conditional, parser recoverability) / semantic_note(conditional).

### 4.9 Validation Invariants V1~V9 (요약)
- V1 No Subset (group minimality). V2 No Duplicate Evidence Groups (group-level만).
- V3 answerable ≡ groups≠∅. V4 S∩H=∅. V5 S∩P=∅ (기존 "허용" 예시 삭제됨).
- V6 Hard Negative Justification: **V6-A** temporal=true → PASS/WARNING/N/A 3상태 (anchor 있는데 확인 실패=WARNING, anchor 자체 없음=N/A, 개정본 연도토큰 없어도 error 아님). **V6-B** temporal=false → scope_mismatch_note 없으면 ERROR. **V6-C** note 작성 규칙.
- V7 TABLE-no-quote는 quote diagnostic에서 miss 아닌 **N/A** (분모 제외, 카운트 보존).
- V8 세 역할 pairwise disjoint. **P∩H=∅는 V8이 유일 소유** (V4/V5 미포함). + Document-Level Role Invariance: document_id는 GoldenItem에서 정확히 한 역할. inter-group 공유는 sufficient 내부에서만. "이 group엔 근거, 저 맥락엔 negative" 직관 → 질문을 쪼개라는 신호.
- V9 Role-Internal Document Uniqueness: intra-group / partial 목록 / hard_neg 목록 내부 유일. **inter-group 공유는 허용**(`G1={A,B}, G2={A,C}` = `(A∧B)∨(A∧C)`), S union 유일성 요구 안 함.
- diagnostic_tags: canonical에서 파생 가능한 상태 중복 저장 금지.

### 4.10 Versioning
- v1.x: semantics 불변 시 regression 비교 가능. v2.0: annotation/metric semantics 변경 → **re-baseline, 점수 직접 비교 금지.**

### 4.11 Non-Goals + corpus manifest 이관
- `published_at` 특정 조건 non-null 강제 / 특정 field를 temporal anchor로 고정 → golden-dataset-spec가 **소유 안 함.** V6-A는 "reliable temporal anchor 최소 하나"라는 semantic requirement만 소유. field contract는 corpus-manifest-spec owner (Ownership Note).

---

## 5. corpus-manifest-spec v1 — 결정과 근거 (**CLOSED**, Notion 확정)

전문은 `corpus-manifest-spec.md` 소유. 요약.

- **Directory binding:** `evaluation/corpus/{corpus_version}/` 가 scope+manifest+raw 물리 결합. `corpus_version`은 corpus-scope.yaml 단일 owner, manifest.jsonl에 반복 저장 안 함.
- **manifest.jsonl canonical fields:** document_id / topic_slug / title / source_type / source_url / source_attachment_name / published_at / target_academic_year / local_path / sha256 / size_bytes / supersedes.
- **document_id:** immutable, lowercase kebab-case, `{topic_slug}-{target-year?}-{variant?}`, revision은 date variant. title mutable / metadata corrigible / **document_id immutable**.
- **topic_slug:** **명시 저장 canonical field** (document_id에서 역파생 안 함 — 문자열 휴리스틱 ambiguous). M7 same-topic family 판정의 결정론적 input.
- **published_at:** date|null. null=신뢰 publication date 확인 불가 (parsing failure 아님). field 누락 금지.
- **target_academic_year:** int|null. **null = N/A (NOT unknown).** title/published_at에서 자동 파생 안 함, 사람이 적용 범위 판정.
- **supersedes:** document_id|null, `new.supersedes = old`. `is_superseded`는 loader 파생(저장 안 함).
- **Raw source recoverability:** `raw/`를 버전 관리에서 제외하므로 `source_url`만으로는 원본 bytes 재현이 보장 안 됨 → `source_attachment_name`(게시글 내 첨부 식별; TXT 게시글·정적 웹페이지 본문 snapshot만 `null`, 첨부 유무와 무관 — ADR-013 2026-12-09·2026-12-15) + `sha256` + `size_bytes`를 REQUIRED로 추가하고 fetch/verify 도구(`scripts/corpus_tools.py`)를 함께 제공. NFR-RE01 재현성의 corpus-side 구현.
- **Membership ≠ Eligibility:** HWP/HWPX 등 미지원 포맷도 manifest 등재+raw 보존 가능. benchmark 제외/`parse_status`/`benchmark_eligible`은 run-level owner (manifest 저장 금지).
- **Corpus-Level Temporal Identifiability (§8, M7):** trigger = `supersedes≠null` OR `동일 topic_slug 문서 존재` (둘 다 manifest-local, 순환 회피 — 미래 hard-negative label에 의존 안 함). 걸린 family는 **pairwise temporal distinguishable** 해야 함(family에 anchor 하나만으론 불충분). anchor는 **non-null/usable value** 필요(field 존재만으론 불충분).
- **Validation M1~M10:** M1 doc_id unique / M2 immutability / M3 source_type enum / M4 target_year null=N/A only / M5 supersedes referential integrity / M6 supersedes no cycle / M7 temporal identifiability(pairwise) / M8 derived-state non-duplication / M9 topic_slug consistency(kebab-case, document_id가 topic_slug prefix) / **M10 raw source integrity & recoverability**(local_path 1:1, size/sha256 일치; 누락 파일·미등록 raw·mismatch·모호한 첨부는 ERROR).

---

## 6. retrieval-benchmark-plan / run-manifest-spec — 작성됨 (DRAFT v0.1)

두 문서 모두 disk에 있다. 전문은 각 문서가 소유하며 아래는 요약이다.

**retrieval-benchmark-plan.md** (protocol owner):
- **Metric roles:** discriminator(Doc Recall@K / MRR) vs product-fit(Sufficiency@K) vs diagnostic(evidence_form별 quote-hit / temporal / lexical slice).
- **Sufficiency@K:** spec의 K-free predicate에 K 주입(재정의 금지, 참조).
- **Experiment protocol (아키텍처 §41과 화해):** Stage1 Screening(hard constraint) → Stage2 Frozen Baseline(P0/C0 통제상수로 고정, embedding 후보 순위) → Stage3 Interaction Check(상위 2개 × chunk config 2~3개, 순위 유지=분리 가능 / rank reversal=조합 비교로 확대). "embedding·chunking 독립"을 **선언**이 아니라 **검증**.
- **P0/C0:** benchmark-plan은 "존재·역할"만, 값은 run manifest.
- **S0:** ADR-001 store 분리의 파생. Stage2에서 store를 통제 상수로 고정하려면 P0/C0과 같은 층위의 baseline search store가 필요. **존재·역할은 benchmark-plan §5가 이미 정의함**(더 이상 OPEN 아님), 실제 값은 run manifest.
- **P0/C0/S0 잠정 고정 허용(OQ2 RESOLVED):** 관련 ADR이 Accepted 되기 전에도 run manifest에서 잠정 frozen baseline으로 고정 가능. **benchmark 통제값 ≠ Phase 1 production 채택.**
- **문서 소유 결정 OQ4~OQ8 확정:** K 스윕 기본 세트 / Quote Hit@K 매칭(정규화 후 exact substring, fuzzy·semantic 금지) / unanswerable item은 후보 순위에 미사용 / run-level evaluability 분모 규칙 / chunk→document ranking(모든 indexed chunk exhaustive search, 문서별 max score, dedup 후 document K, Stage 2/3 metadata filtering 미적용).
- **Small-n caveat:** pilot 질문 ~50개면 slice당 ~8개 → slice metric은 진단 신호로만, 후보 탈락/선정 독립 근거 금지.
- **diagnostic slice:** quote-hit은 evidence_form(PROSE/TABLE)로 세그먼트 (표 오염 vs chunking 실패 구분).

**run-manifest-spec.md** (실행 기록 owner): Run Manifest 위치·YAML 구조, field type/enum, stage별 required field, 실제 P0/C0/S0와 candidate embedding 구성의 **기록 형식**, `benchmark_series_id`, eligibility/exclusion 실행 결과, runtime·result artifact 참조, RM1~RM12 validation. 의미와 기술 채택은 소유하지 않는다.

**남은 Open Authoring (plan):** Stage 1 result artifact schema 강제, Stage 1 numeric threshold calibration, Stage 3 대안 chunking config 후보군, pilot corpus dry-run evaluability 확인.

---

## 7. ADR-001 (Embedding Model) / ADR-003 (Search Store) — 작성 당시 결정 기록

> 현재 상태: ADR-001 `Accepted`(2026-09-26), ADR-003 `Proposed`. 아래는 skeleton 작성 시점(2026-09-03)의 결정 기록이다.

- **Store 분리 — 확정 (2026-09-03).** ADR-001 = Embedding Model 단독, Search Store = ADR-003. 근거: dense-only + 소규모(문서 수십, chunk 수백~수천)에선 exact search 충분, ANN 불필요 → **store가 retrieval 품질을 거의 결정 안 함(double-count 금지).** store 진짜 driver = metadata filtering / 운영 복잡도 / **Postgres 통합(pgvector)** / Phase 2 hybrid. store 핵심 질문: "전용 Vector DB 필요한가, pgvector면 되는가".
  - **§41과의 화해:** §41이 조합 비교를 요구하는 실제 대상은 **Embedding↕Chunking** 상호작용(→ Stage3 interaction check)이며 store는 거기 거의 참여 안 함. 형식상 §41 문구와 어긋나므로 판단 근거를 ADR-001 §2.1에 남김.
  - **★ 분리의 대가 — S0(baseline search store) 필요.** embedding 후보를 Stage2에서 비교하려면 store가 통제 상수로 고정돼야 함. P0/C0과 같은 층위. **존재·역할은 retrieval-benchmark-plan §5가 정의 완료 / 실제 값은 run-manifest-spec owner.** S0로 무엇을 쓰든 그게 Phase 1 채택 store가 되는 건 아님(편의가 결정을 잠식하지 않게 분리).
- **Local execution = hard constraint 아님, Decision Driver.** "로컬 실행 가능"을 hard constraint로 박으면 Phase 3 serving을 Phase 1에 소급 강제. 대신 driver(로컬 가능성 / migration cost / 자원 요구량)로. → Stage1에서 API 모델(OpenAI) 안 떨굼.
  - **자원 hard constraint 재정의:** "실행 가능성"(모호) 대신 "로컬로 돌린다면 budget 내"(로컬 후보에만 조건부, API 후보는 N/A). Qwen3 대형 VRAM 초과면 로컬 후보로 탈락, OpenAI는 자원 N/A로 통과 후 품질 평가.
- **후보 shortlist:** BGE-M3 / Qwen3-Embedding / Kanana / OpenAI text-embedding-3-large / EmbeddingGemma.
- **Proposed에서 지금 채울 수 있는 섹션:** Status / Context / Decision Drivers / Hard Constraints / Open Dependencies / Revisit Triggers. Decision/Rationale/Alternatives 결과표 = benchmark 후 (TBD 아니라 "입력: Benchmark Plan v1 Stage2" placeholder).

---

## 8. 현재 상태

**닫힌 것:**
- golden-dataset-spec v1 — validation 층까지 확정.
- corpus-manifest-spec v1 — validation 층까지 확정.
- retrieval-benchmark-plan v0.1 / run-manifest-spec v0.1 — disk에 작성됨.
- pilot corpus package — `evaluation/corpus/pilot-v0.1/`. `main`에 병합되어 있다(과거 `data/pilot-corpus` 브랜치 이름에 의존하지 말 것). corpus-scope.yaml + manifest.jsonl 7건(PDF 6, HWP 1) + raw 7건. `raw/`는 git-ignored이므로 로컬 디스크에서 확인한다.
- Golden v1 canonical dataset — 15 items, schema/semantic validation 통과, `canonical_valid=true`.

**corpus-scope.yaml:** `in_scope: academic-calendar, admission-guide, curriculum-plan, afterschool-fee` / `known_absent: meals, timetable, neis-school-schedule-json`.

**manifest 등록 문서 7건과 개정 체인**(`academic-calendar` 0223 → 0312 → 0409 → 0618, 네 원본 모두 보존): 실제 값은 `corpus-manifest-spec.md`와 `manifest.jsonl`이 소유한다. 여기 복제하지 않는다.

### 8.1 Golden Dataset v1 — 현재 상태

```
items                : 15 (canonical)
question_type        : RESOLVED  (taxonomy owner = golden-dataset-spec §2.1)
JSON Schema          : RESOLVED  (Draft 2020-12, evaluation/schemas/golden-dataset-v1.schema.json)
schema validation    : PASS
semantic validation  : PASS  (V1~V9)
canonical_valid      : true
status               : CANONICAL_VALID
canonical artifact   : evaluation/datasets/golden-v1.jsonl
```

- canonical 파일: `evaluation/datasets/golden-v1.jsonl`. Candidate provenance와 라벨링 근거는 `golden-v1.candidates.jsonl`, `golden-v1-review.md`에 남긴다.
- `scripts/golden_tools.py`는 JSON parsing → schema → semantic 순으로 검사한다. canonical path가 오류 없이 통과하면 `CANONICAL_VALID` / `canonical_valid=true` / exit **0**, 미발행 candidate는 exit **2**, 오류는 exit **1**이다.
- taxonomy와 schema, canonical publication 및 Stage 1 deterministic sample artifact가 모두 RESOLVED다.
- 라벨링 재현 한계는 review 문서가 소유한다(HWP 표 셀 관계 문항 보류, 공식 사이트 최신성 미재확인 등).

## 9. OPEN — 아직 미정인 것

닫힌 항목은 §8과 Current Milestone에 있다. 아래만 열려 있다.

1. **multi-group 후보 탐색.** 2025 여름방학 공사 안내 가정통신문은 원문 확인 결과 여름방학 시작일을 독립 증명하지 못해 기각됐고, 2026 변경 안내의 첨부는 별도 가정통신문이 아니라 `2026.06.18` 개정 학사일정이었다. **Sufficiency@K ≠ Document Recall@K를 실증할 다른 multi-group 후보가 여전히 필요하다.**
2. **temporal 케이스 범위.** 학사일정 개정본(같은 학년도)만으로 갈지, 2025 요강을 추가해 "다른 학년도" 케이스도 볼지. 현재 admission은 2027만 있어 "2025 vs 2027" hard-negative 재료가 없다.
3. **M9 역방향(prefix→slug consistency)** 자동 warning 대 수동 확인. lean: 수동(prefix→slug 역추론은 또 문자열 휴리스틱이라 topic_slug 명시저장 이유와 모순). **미확정.**
4. **`academic-calendar-2026-0409` 게시일 재확인.** title은 "2026.04.09"인데 `published_at`은 `2026-04-10`. 체인 4건의 편차가 0/4/1/0일로 제각각이라 "제목=적용일, published_at=게시일" 단일 규칙으로 설명되지 않는다. 오타 수정이 아니라 **원문 게시일 재확인**이 맞는 조치. M7은 4건 모두 distinct라 어느 쪽이든 통과.
5. ~~로컬 후보 자원 상한 수치 미확정~~ — **해소 (2026-09-26, ADR-001 §4.3/§4.5 owner decision)**: reference profile은 RTX 4090 24 GiB / 128 GiB class, warm GPU retrieval p95 <= 100 ms, VRAM/RAM/indexing은 feasibility로 판정한다.
6. **golden-dataset-spec 잔여 authoring 항목:** `diagnostic_tags` vocabulary, `temporal_conflict` machine validation rule 구체화, canonical example 세트.
7. **M2/M4 authoring review.** document ID immutability와 `null = N/A` 의미는 단일 snapshot 정적 validator가 자동 판정할 수 없어 사람 검토로 남는다.
8. **Host stability 확인 (운영, ADR 조건 아님).** 2026-09-26 retrieval latency v0.2 측정 중 Qwen3 / CPU run에서 kernel `Bad pagetable`이 발생했다. 이 run은 INCOMPLETE이며 재실행하지 않았다(ADR-001 §4.4 Incident). 원인은 미확인이다. CPU workload를 다시 돌리기 전에 host 안정성부터 확인한다.

### 9.1 작업 환경 (결정 아님, 현재 측정치)

2026-09-03 기록: 당시 개발 머신은 discrete NVIDIA GPU 없음(`/dev/dxg`만 = WSL2 paravirt, CUDA 불가), Intel Core 5 120U, RAM은 WSL2 할당량 기준이었다. 실측 기록은 `docs/adr/ADR-001-embedding-model.md` §4.2가 소유한다. Stage 2/3와 latency 측정은 i9-13900K / RTX 4090 host에서 수행했다. Phase 1 embedding decision의 reference profile은 ADR-001 §4.5가 소유한다.

- **이것은 permanent architecture decision이 아니라 한 시점의 하드웨어 관찰이다.** 아키텍처나 모델 선택을 여기에 고정하지 말 것.
- **GPU는 M1 완료에 필수가 아니다.** canonical Golden publication, schema, tests, Stage 1 sample artifact 준비는 전부 CPU-only로 가능하다.
- CPU-only는 품질이 아니라 latency에 불리하다. 따라서 Stage 1에서 후보를 떨구는 근거가 아니라 Stage 2에서 드러낼 항목이다.
- RAM 수치를 불변 상한으로 쓰려면 호스트 사양 확정이 먼저다(`.wslconfig`로 조정 가능).

## 10. 다음 작업 시퀀스

```
canonical Golden v1 publication                         ✓
Stage 1 sample artifact                                 ✓
provisional P0 / C0 / S0 → Run Manifest                 ✓
embedding candidate selection (Stage 1)                 ✓
comparable-run readiness (RM6 collection 검증)            ✓
Stage 2 / Stage 3 실측                                   ✓
retrieval latency / resource 측정                        ✓
ADR-001 Accepted (Kanana) / ADR-002 C0 Accepted         ✓   ← M3 COMPLETE
        ↓
generation 평가 (Faithfulness/Groundedness, LLM-as-a-Judge 신뢰성) — LLM Provider 결정 필요
        ↓
Phase 1 exit criteria 정의 후 Phase 1 완료 판정
        ↓ (병행 가능)
ADR-003 (Search Store) / ADR-002 Parser — 품질 benchmark가 아닌 운영·대안 비교 근거로 결정
```

---

_Last updated: 2026-09-26. 이 문서는 context recovery 용도이며, commit SHA나 PR 번호를 dependency로 삼지 않는다. 상태가 의심되면 owner 문서와 validator 실행 결과를 확인한다._
