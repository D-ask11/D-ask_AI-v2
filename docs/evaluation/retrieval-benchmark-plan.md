# Retrieval Benchmark Plan

# 0. Draft Status

```
Status: DRAFT (v0.1)
```

이 문서는 초안이다. 이 문서가 소유하는 protocol 결정은 §10에 기록하고, cross-document ownership resolution은 §11에서 추적한다. 남은 구현·실측 과제는 Open Authoring Tasks에 기록한다.

---

# 1. Purpose & Scope

## 1.1 목적

이 문서의 목적은 **특정 embedding 모델을 선택하는 것이 아니다.**

이 문서의 목적은 embedding 후보를 **공정하고 재현 가능하게 비교하기 위한 benchmark protocol**을 정의하는 것이다.

```
이 문서가 답하는 질문:
"후보들을 어떤 절차와 통제 조건 아래에서, 어떤 지표로 비교하는가?"

이 문서가 답하지 않는 질문:
"어떤 embedding 모델을 쓸 것인가?"
```

후자는 `ADR-001-embedding-model.md`가 이 문서의 Stage 2 / Stage 3 출력을 입력으로 받아 결정한다.

## 1.2 이 문서가 소유하는 것

- Phase 1 retrieval benchmark의 **stage 구조** (Stage 1 / Stage 2 / Stage 3)
- `K`의 정의 위치 (golden-dataset-spec의 K-free predicate에 K를 적용하는 layer)
- `Sufficiency@K` aggregation
- `Document Recall@K` 정의
- `MRR` 정의
- `Quote Hit@K` aggregation (golden-dataset-spec V7의 N/A 원칙을 적용)
- benchmark run 단위의 **GoldenItem evaluability / 분모 처리 규칙**
- `P0` (baseline parser) / `C0` (baseline chunking) / `S0` (baseline search store)의 **존재와 역할**
  - 실제 값은 소유하지 않는다 (§5.1, §9)
- embedding × chunking interaction check 절차와 **rank reversal 발생 시 결정 규칙**
- Stage 간 candidate 진출/탈락 절차 (스코어링 기준이 아니라 절차)
- difficulty / challenge score의 정의와 산출 규칙
  - 실제 산식과 bucket 기준은 아직 작성하지 않는다 (§11 OQ1, Open Authoring Tasks)

## 1.3 이 문서가 소유하지 않는 것

다음은 이 문서에서 결정하지 않는다.

```
GoldenItem canonical schema
evidence_groups semantics
sufficient() predicate 자체 (K-free 정의)
corpus manifest field contract
document_id / topic_slug 규칙
특정 embedding 모델
특정 parser
특정 chunking 알고리즘 및 실제 chunk size
특정 vector store / search store 제품
P0 / C0 / S0의 실제 값
top-k의 실제 값 (run별; protocol 기본값은 §3.1 소유)
runtime / hardware 실측값
question_type taxonomy
difficulty / challenge score의 실제 산출값
generation / answer quality 평가
system EvidenceDecision threshold
Agent / Tool Calling 평가
BM25, Hybrid Search, Reranker 관련 결정 (Phase 2, §2)
```

이 항목은 각각 golden-dataset-spec, corpus-manifest-spec, ADR-001, ADR-002(parser/chunking, 예약됨), ADR-003, Run Manifest 등 별도 문서가 소유한다.

---

# 2. Phase 1 Scope: Dense Retrieval Baseline

## 2.1 Phase 1 = Dense Retrieval Baseline

이 문서가 정의하는 benchmark protocol은 **Dense Retrieval 단독 baseline**을 비교 대상으로 한다.

```
Phase 1 후보 축:
  embedding model
  chunking strategy

Phase 1 고정 축 (benchmark 목적상 통제):
  parser  (P0)
  search store (S0)
```

## 2.2 Phase 2 Scope (Non-Goal for this document)

다음은 이 문서가 정의하는 Phase 1 protocol에 포함되지 않는다.

```
BM25 / sparse retrieval
Hybrid Search (sparse + dense 결합)
Reranker
```

이들은 Phase 2 항목이며, Phase 2 benchmark protocol은 별도 문서가 필요할 때 이 문서를 참조하되 새로 정의한다. 이 문서의 Stage 구조, metric 정의, P0/C0/S0 개념은 Phase 2에서 재사용될 수 있지만 그 확장은 이 문서의 범위가 아니다.

---

# 3. Metrics

> golden-dataset-spec §1.2는 `K`, `Sufficiency@K` aggregation, `Document Recall@K`, `MRR`, `Quote Hit@K` aggregation을 명시적으로 소유하지 않는다고 선언한다. 이 문서가 그 owner다.

### Metric roles

각 metric은 서로 다른 질문에 답한다.

```
Product-fit
  Sufficiency@K
  → top-K evidence가 EvidenceDecision에 필요한 최소 충분 집합을 완성하는가
  → Stage 2/3 primary ranking metric

Discriminator
  Document Recall@K / MRR
  → embedding 후보 사이의 coverage·초기 순위 차이를 세밀하게 구분하는가
  → secondary metric이며 단독으로 product success를 뜻하지 않음

Diagnostic
  evidence_form별 Quote Hit@K / temporal slice / lexical slice
  → 성능 차이의 원인을 좁히는가
  → 후보 탈락·선정의 독립적 근거로 사용하지 않음
```

이 역할 구분 때문에 `Sufficiency@K`를 primary로 두고, discriminator와 diagnostic 결과는 primary 결과의 해석과 원인 분석에 사용한다.

## 3.1 K의 위치

golden-dataset-spec §5는 다음 K-free predicate를 정의한다.

```
sufficient(retrieved_document_ids) = true

iff

∃ evidence_group g:
  doc_ids(g) ⊆ retrieved_document_ids
```

이 predicate는 `K`를 모른다. `K`는 retrieval 결과를 top-K로 자르는 benchmark 실행 층위의 개념이므로, golden-dataset-spec이 아니라 이 문서가 소유한다.

```
retrieved_document_ids
= 전체 retrieval 결과가 아니라
  top-K cutoff가 이미 적용된 document_id 집합
```

이 문서는 `Sufficiency@K`가 위 predicate에 top-K 결과를 대입한 것이라는 **정의**를 소유한다. 특정 benchmark run에서 실제로 어떤 K 값(들)을 사용했는지는 run manifest가 기록한다 (§5, §9).

이 문서는 protocol 상 **여러 K에 대해 스윕(sweep)하여 보고할 것을 요구**한다. pilot-v0.1의 기본 세트는 다음과 같다.

```
K = {1, 3, 5}
```

이 세 값은 첫 결과의 정확도를 보는 `K=1`, 작은 retrieval context를 보는 `K=3`, pilot-v0.1의 전체 7문서를 반환하지 않으면서 더 넓은 recall을 진단하는 `K=5`를 함께 관찰하기 위한 기본값이다.

run manifest는 실제 K 세트를 기록한다. 기본 세트를 변경할 수는 있지만 비교 시작 전에 값을 고정하고 변경 사유를 기록해야 한다. K 세트가 다른 run은 동일 조건의 직접 비교 대상으로 취급하지 않는다 (§10 OQ4 결정).

## 3.2 Sufficiency@K

```
Sufficiency@K(item, retrieved_document_ids) =
  sufficient(top_K(retrieved_document_ids))
```

Aggregate:

```
Sufficiency@K (dataset) =
  mean over item ∈ Evaluable(run) :
    Sufficiency@K(item, retrieved_document_ids)
```

### 3.2.1 분모 — answerable item만 포함

`evidence_groups == []`인 item(= `answerable = false`, golden-dataset-spec §6.1)은 predicate 정의상 어떤 K, 어떤 retrieval 결과에서도 `sufficient() = false`가 강제된다. 이런 item을 분모에 포함하면 "retrieval 품질이 낮다"와 "애초에 이 item은 구조적으로 sufficient 될 수 없다"를 구분하지 못한다.

따라서:

```
Sufficiency@K, Document Recall@K, MRR (§3.3, §3.4)
분모 = answerable item만

unanswerable item의 retrieval 거동 평가
→ v0.1 retrieval benchmark의 scoring 범위 밖
→ dataset 내 unanswerable item 수는 별도 보고
→ 향후 generation / EvidenceDecision 평가에서 다룸
```

v0.1에서는 unanswerable item에 대한 별도 retrieval 진단 점수를 만들지 않으며 embedding 후보의 진출·순위 결정에도 사용하지 않는다 (§10 OQ6 결정).

### 3.2.2 Run별 evaluability — §4 참조

`answerable = true`이더라도 해당 run의 parser(P0)가 evidence document를 파싱하지 못해 모든 evidence_group이 benchmark-ineligible해지면, 그 item은 해당 run에서 **평가 불가**로 분모에서 제외한다 (§4.3).

## 3.3 Document Recall@K

```
S(item) = union(all evidence_group document_ids)   # golden-dataset-spec §7 표기 재사용

Document Recall@K(item, retrieved_document_ids) =
  |S(item) ∩ top_K(retrieved_document_ids)| / |S(item)|
```

Aggregate는 Sufficiency@K와 동일하게 `Evaluable(run)` 위에서 item별 평균(macro-average)과 micro-average를 모두 계산한다. 둘 다 secondary metric으로 보고하며 primary ranking metric은 `Sufficiency@K`다.

macro-average와 micro-average가 서로 다른 후보 순위를 만들면 어느 한쪽을 사후 선택하지 않는다. 그 차이는 문항별 evidence set 크기와 multi-document 문항 비중이 결과에 영향을 주고 있다는 진단 신호로 함께 보고한다.

### 3.3.1 partial_evidence_items는 분자에 포함하지 않는다

`Document Recall@K`의 relevant set은 `S(item)`(sufficient evidence union)만 사용한다. `partial_evidence_items`는 golden-dataset-spec §3.5에 의해 그 자체로는 어떤 group도 완성하지 못하는 문서이므로 포함하지 않는다.

### 3.3.2 Sufficiency@K와 Document Recall@K가 다른 이유

`Document Recall@K`는 group 구조를 무시하고 evidence document 전체의 커버리지만 본다. 반면 `Sufficiency@K`는 하나의 evidence_group **전체**가 top-K 안에 들어와야 true다.

```
G1 = {A, B}
G2 = {C}

top_K = {A, C}

Document Recall@K = |{A, C}| / |{A, B, C}| = 2/3
Sufficiency@K      = sufficient({A, C})
                    = (G1 ⊆ {A,C})? no  OR  (G2 ⊆ {A,C})? yes
                    = true   (G2 = {C} 단독으로 충분)
```

두 지표가 divergence를 보이는 사례(예: 여러 group에 evidence가 걸쳐 있지만 어느 group도 완성하지 못하는 경우)를 pilot corpus에서 아직 실증하지 못했다는 점은 ADR-001 §8 Open Dependencies에 이미 기록되어 있다. 이 문서는 그 실증 여부와 무관하게 두 지표의 **정의**를 소유한다.

## 3.4 MRR (Mean Reciprocal Rank)

```
relevant(item) = S(item)   # §3.3과 동일한 relevant set 정의 재사용

RR(item, ranked_document_ids) =
  1 / rank(첫 번째 d ∈ ranked_document_ids such that d ∈ relevant(item))
  (relevant(item)에 속하는 document가 결과에 전혀 없으면 0)

MRR = mean over item ∈ Evaluable(run) : RR(item, ranked_document_ids)
```

`MRR`은 K로 자르지 않은 순위 전체(또는 실행상 합의된 상한 `K_max`) 위에서 계산한다. `K_max`의 의미와 비교 가능성 규칙은 이 문서가 소유하고, 특정 run의 실제 값은 run manifest가 소유한다. 동일 benchmark series에서 MRR을 직접 비교하는 run은 같은 `K_max`를 사용해야 하며 변경 시 새로운 series로 취급한다.

`answerable(item) = true`이면 `S(item) ≠ ∅`가 golden-dataset-spec V3/§6.1에 의해 보장되므로 `relevant(item)`이 공집합이 되는 경우는 없다.

## 3.5 Quote Hit@K (진단 지표)

### 3.5.1 분모 — V7 N/A 처리 상속

golden-dataset-spec V7은 다음을 정의한다.

```
evidence_form = TABLE AND quote is absent
→ quote-dependent diagnostic에서 N/A (miss 아님)
```

이 문서는 `Quote Hit@K` aggregation에서 이 원칙을 그대로 적용한다.

```
Quote Hit@K 분모 =
  quote가 존재하는 evidence item 전체
  (TABLE-no-quote item은 분모에서 제외, 제외 개수는 별도 보존)
```

### 3.5.2 매칭 단위 — document-level

golden-dataset-spec §4.1에 의해 v1 canonical anchor는 `document_id`뿐이며 `chunk_id`나 parser-specific offset은 canonical ground truth가 아니다. 따라서 이 문서는 `Quote Hit@K`을 **retrieved document의 전체 파싱 텍스트 내 quote 존재 여부**로 정의한다 (chunk 경계 안에 quote가 들어왔는지는 보지 않는다).

```
Quote Hit@K(item, retrieved_document_ids) =
  ∃ e ∈ (evidence items with quote):
    e.document_id ∈ top_K(retrieved_document_ids)
    AND normalize(e.quote) ⊆ normalize(parsed_text(e.document_id))
```

`normalize(text)`는 다음 순서를 정확히 적용한다.

1. Unicode NFC로 정규화한다.
2. 하나 이상의 Unicode whitespace(공백, 탭, 개행 포함)를 ASCII 공백 하나로 치환한다.
3. 문자열 양끝의 공백을 제거한다.

정규화된 quote가 정규화된 전체 문서 텍스트의 **exact substring**이면 hit다. 대소문자 변환, 문장부호 제거·치환, OCR 교정, fuzzy/semantic matching은 적용하지 않는다. parser 차이로 quote가 보존되지 않은 경우는 miss로 남겨 parser 의존 진단 신호를 보존한다 (§10 OQ5 결정).

### 3.5.3 진단 지표로서의 위치

`Quote Hit@K`은 parser 출력에 의존하고 chunk-level 정밀도를 반영하지 못하므로 **Stage 2/3 candidate 선정의 primary metric이 아니라 보조 진단 지표**로 취급한다. Primary ranking metric은 `Sufficiency@K`다 (§6.2).

### 3.5.4 evidence_form별 세그먼트 보고

`Quote Hit@K`는 전체 집계와 함께 quote가 존재하는 evidence item의 `evidence_form`별로 분리해 보고한다.

```
PROSE
TABLE
LIST
```

특히 PROSE와 TABLE의 차이는 quote-hit 저하가 일반 텍스트 추출 문제인지 TABLE serialization을 포함한 parser 처리 문제인지 좁히는 진단 신호다. TABLE-no-quote item은 §3.5.1에 따라 TABLE slice에서도 N/A로 제외하고 그 수를 보존한다.

이 metric은 document 전체의 파싱 텍스트를 사용하므로 chunk 경계 손실을 측정하지 않는다. chunking 때문에 quote가 여러 chunk로 분리되는 현상을 진단하려면 parser/chunking 확정 후 별도의 chunk-level diagnostic이 필요하다.

### 3.5.5 표본 규모 경고

pilot Golden Dataset 규모가 약 50문항일 때 `evidence_form`, temporal, lexical 등의 slice로 나누면 slice당 표본이 한 자릿수(약 8개 내외)까지 줄어들 수 있다.

이 규모의 slice metric은 **진단 신호로만** 사용하고 후보 탈락·선정의 **독립적 근거로 사용하지 않는다.** Golden Dataset이 확대되어 slice별 표본 규모와 불확실성을 별도로 평가할 수 있기 전까지 이 제한을 모든 slice-level diagnostic에 적용한다.

---

# 4. Corpus Membership vs Benchmark Eligibility

corpus-manifest-spec §7은 다음을 이미 선언한다.

```
Corpus membership ≠ Benchmark eligibility
parse_status, benchmark_eligible → manifest에 저장하지 않음, run-level owner가 소유
```

이 문서가 그 run-level owner다. 이 절은 그 구분을 이 benchmark의 실행 층위에서 구체화한다.

## 4.1 Document-level Eligibility

```
benchmark_eligible(document, run) =
  run에 고정된 parser(P0)가 해당 document.source_type / 실제 파일을
  성공적으로 파싱할 수 있는가
```

이 값은 corpus manifest에 저장하지 않는다 (M8, corpus-manifest-spec §6.2). 이 문서는 그 계산 규칙의 존재만 소유하며, 특정 run에서의 실제 pass/fail 결과는 해당 run의 실행 기록(run manifest 또는 그 부속 로그)이 소유한다.

pilot-v0.1 예시: `afterschool-fee-2026-s1`은 `source_type = HWP`다. P0가 어떤 parser로 확정되든 이 문서는 그 선택을 하지 않지만, **P0가 HWP를 지원하지 않는 경우** 이 문서가 정의한 규칙에 따라 해당 document는 그 run에서 benchmark-ineligible로 취급되어야 한다 — manifest에서 제거되거나 corpus membership을 잃는 것이 아니다.

## 4.2 Group-level Eligibility

```
group_eligible(g, run) =
  ∀ doc ∈ doc_ids(g): benchmark_eligible(doc, run)
```

## 4.3 GoldenItem Evaluability (run-scoped, derived)

```
Evaluable(item, run) =
  answerable(item)
  AND ∃ g ∈ evidence_groups(item): group_eligible(g, run)
```

`Evaluable(item, run) = false`인 answerable item은 §3.2/§3.3/§3.4 metric의 분모에서 제외하고, 제외된 item 수와 사유(어떤 document/parser 제약 때문인지)를 별도로 보존한다.

이것은 golden-dataset-spec V7을 확장하거나 재정의한 규칙이 아니다. V7은 quote-dependent validation의 TABLE-no-quote N/A semantics만 계속 소유한다. 이 절의 규칙은 corpus-manifest-spec이 run-level owner에 위임한 parser eligibility를 이 benchmark의 분모에 적용하는 독립적인 run-level evaluability 규칙이며, 그 owner는 이 문서다 (§10 OQ7 결정).

이 규칙이 존재하는 이유는 동일하다: parser 한계로 인해 애초에 sufficient 될 수 없는 item을 "retrieval 실패"로 채점하면 embedding 후보 비교가 parser 한계에 의해 왜곡된다.

---

# 5. Baseline Controls: P0 / C0 / S0

## 5.1 존재·역할 vs 실제 값

ADR-001 §2.1과 ADR-003 §2.3은 이미 다음을 선언했다.

```
S0 (baseline search store)
  존재·역할 = retrieval-benchmark-plan owner   ← 이 문서
  실제 값   = run manifest owner
```

이 문서는 동일한 분리를 `P0`(baseline parser), `C0`(baseline chunking)에도 일관되게 적용한다. golden-dataset-spec §4.4는 이미 parser가 미정임을 전제로 TABLE evidence locator 규칙을 설계했고, ADR-001/ADR-003은 P0/C0을 S0과 같은 층위의 개념으로 이미 언급하고 있다 — 이 문서가 그 존재·역할을 공식화한다.

```
P0 (baseline parser)
  존재·역할 = 이 문서 owner
  실제 값   = run manifest owner

C0 (baseline chunking config)
  존재·역할 = 이 문서 owner
  실제 값   = run manifest owner

S0 (baseline search store)
  존재·역할 = 이 문서 owner (ADR-003 §2.3에서 이미 위임됨)
  실제 값   = run manifest owner
```

P0/C0/S0의 실제 값은 관련 ADR이 Accepted되기 전에도 run manifest에서 **잠정 frozen baseline**으로 고정할 수 있다. 이는 Stage 2의 실험 통제를 위한 값이며 Phase 1 production 채택을 의미하지 않는다. 이 규칙은 ADR-003 §2.3이 S0에 대해 이미 확정한 "benchmark 통제값은 production 채택이 아니다"라는 원칙을 P0/C0에도 동일하게 적용한 것이다. ADR-002(parser/chunking, 아직 작성되지 않음)와 ADR-003은 Stage 3의 실측 조합 결과를 입력으로 각 축의 최종 채택을 별도로 결정한다 (§11 OQ2).

S0는 비교 가능한 benchmark series 안에서 모든 run에 동일하게 적용한다. S0를 바꾸면 새로운 series로 취급하며 기존 series의 결과와 직접 순위를 비교하지 않는다. `benchmark_series`의 의미와 비교 규칙은 이 문서가 소유하고, Run Manifest Spec은 `benchmark_series_id`와 실제 P0/C0/S0 기록 형식을 소유한다 (§11 OQ3).

## 5.2 왜 얼려야 하는가 (Confound 방지)

Stage 2에서 embedding 후보를 비교할 때 parser와 chunking과 store가 후보마다 다르면, 순위 차이가 embedding 품질 때문인지 다른 축 때문인지 구분할 수 없다. 따라서 Stage 2는 P0/C0/S0을 **상수**로 고정하고 embedding만 변수로 둔다.

## 5.3 Benchmark Series와 직접 비교 가능성

`benchmark_series`는 동일 protocol, 동일 입력과 stage별 frozen 조건 아래에서 결과를 직접 비교하기 위한 run 집합이다.

동일 series의 모든 Stage 2/3 run은 다음 값을 공유한다.

- Benchmark Plan version
- corpus version과 manifest byte identity
- Golden Dataset version과 byte identity
- P0 parser 실제 구성
- S0 search store 실제 구성
- K set과 K_max

Stage 2 run은 C0 chunking 실제 구성도 공유한다. Stage 3에서는 embedding × chunking interaction을 측정하므로 chunking config가 의도적으로 달라질 수 있다.

위 shared field가 달라지거나 S0가 바뀌면 새 `benchmark_series`로 기록하고 기존 series 결과와 직접 순위를 비교하지 않는다. hardware/runtime가 다른 run의 retrieval 품질 결과는 같은 series에 기록할 수 있지만 latency·throughput 수치는 직접 비교하지 않는다.

`benchmark_series_id`의 field contract와 실제 실행값 기록 형식은 Run Manifest Spec이 소유한다.

---

# 6. Staged Protocol

## 6.1 Stage 1 — Cheap Screening

### 목적

전체 corpus/golden dataset에 대해 비용이 큰 평가를 돌리기 전에, **명백히 부적합하거나 실행 불가능한 후보**를 저비용으로 제거한다. 이 단계는 후보를 순위화하지 않는다 — PASS / FAIL만 산출한다.

### 점검 항목

```
1. Operability
   - 후보 모델을 실제로 호출해 embedding을 생성할 수 있는가
   - 출력 차원, 정규화 여부 등 기본 스펙 확인

2. Hard constraint (local 후보에만 조건부 적용, ADR-001 §4)
   - local 후보: 자원 budget(VRAM/RAM 등, 실제 상한은 ADR-001 §4.3에서 확정)을 초과하는가
   - API 후보: 이 항목 N/A로 통과 (§7 참조)

3. 저비용 품질 프록시
   - golden dataset 전체가 아닌 소규모 샘플(또는 도메인 대표 문장 쌍)에서
     명백히 깨진 임베딩(예: 무관한 문장 간 유사도가 비정상적으로 높음/낮음)이 아닌지 확인

4. 대략적 처리량/latency 추정
   - 후보 전체를 Stage 2로 넘기기 전, 그로테스크하게 느린 후보를 조기 식별
```

### 산출물

```
PASS / FAIL 목록 + 각 FAIL의 사유 (hard constraint / operability / gross latency)
```

Stage 1은 품질로 후보를 떨어뜨리지 않는다 — 오직 실행 불가능성 또는 하드 제약 위반만으로 제거한다.

## 6.2 Stage 2 — Frozen Baseline Ranking

### 조건

```
P0, C0, S0 = 고정 (§5)
변수 = Stage 1을 통과한 embedding 후보 전체
```

### 절차

1. 각 embedding 후보로 `(P0, C0)` 파이프라인 산출 chunk를 인덱싱한다 (`S0` 위에).
2. `Evaluable(item, run)` (§4.3)에 해당하는 golden dataset 전체에 대해 retrieval을 실행한다.
3. §3에서 정의한 지표를 계산한다.
   - Primary: `Sufficiency@K`
   - Secondary: `Document Recall@K`, `MRR`, `Quote Hit@K`(진단)

### 산출물

```
embedding 후보 ranked list (primary metric 기준)
+ secondary metric 병기
+ 제외된 item 수/사유 (§4.3)
```

이 ranked list가 ADR-001 §1의 "Stage2 순위" 입력이다.

## 6.3 Stage 3 — Embedding × Chunking Interaction Check

### 목적

System-Architecture §41이 요구하는 "Embedding ↕ Chunking" 조합 단위 비교를 수행한다. Stage 2는 chunking을 `C0`로 고정했으므로, 다른 chunking 설정에서도 Stage 2 순위가 유지되는지 확인해야 한다.

### 조건

```
P0, S0 = 고정 (Stage 2와 동일)
변수 1 = Stage 2 상위 embedding 후보 2개
변수 2 = 2~3개의 대안 chunking config (C0 포함 또는 별도 C1..C3, 실제 값은 run manifest)
```

Stage 2를 완료한 후보가 2개보다 적으면 완료 후보 전부를 진출시킨다. 2위 cutoff에서 primary metric이 동률이면 동률 후보를 모두 진출시켜 임의의 tie-break로 interaction check 대상을 탈락시키지 않는다. 실제 진출 후보와 기본값에서 벗어난 사유는 run manifest에 기록한다 (§10 OQ4 결정).

### 절차

1. 상위 embedding 후보 × 각 chunking config 조합마다 인덱싱 및 retrieval을 실행한다.
2. 각 조합에서 `Sufficiency@K` (및 secondary metric)를 계산한다.
3. chunking config별로 embedding 후보의 상대 순위를 비교한다.

## 6.4 Rank Reversal Rule

### 정의

```
rank reversal =
  Stage 2 순위(C0 기준)에서 embedding A > B였는데,
  Stage 3의 어떤 chunking config에서 B > A로 뒤바뀌는 경우
```

### 결정 규칙

```
rank reversal이 관찰되면
→ embedding과 chunking을 각각 독립적인 축의 "최고 성능"으로 따로 선택하지 않는다.
→ ADR-001 / ADR-002의 최종 결정은 Stage 3에서 실제로 함께 측정된
  (embedding, chunking) 조합(pair) 단위의 성능에 근거해야 한다.
```

즉 "Stage 2에서 1등인 embedding" + "어딘가 다른 비교에서 좋다고 알려진 chunking"을 조합해서 채택하는 방식은 금지된다. rank reversal이 없다면(순위가 chunking에 걸쳐 안정적이라면) embedding 선택은 chunking 선택과 상대적으로 독립적으로 다뤄도 되지만, 그 경우에도 최종 결정 근거는 Stage 3 실측 조합 데이터여야 한다.

---

# 7. Local Execution Is Not a Phase 1 Hard Constraint

ADR-001 §3/§4가 이미 확립한 원칙을 이 문서의 protocol 층위에서 재확인한다.

```
"로컬 실행 가능"은 hard constraint가 아니라 decision driver다.
```

이유: 로컬 실행을 hard constraint로 두면 Phase 3(local LLM serving)의 결정을 Phase 1에 소급 강제하게 된다.

이 문서의 Stage 1(§6.1)은 이 원칙을 다음과 같이 반영한다.

```
자원 budget 하드 제약(§6.1 항목 2)은 local 후보에만 조건부 적용된다.
API embedding 후보는 이 하드 제약에서 N/A로 자동 통과하며,
Stage 1의 나머지 점검(operability, 품질 프록시, latency)만 거친 뒤 Stage 2로 진출한다.
```

따라서 API 기반 embedding 모델도 Stage 2/3의 정식 후보가 될 수 있다. 운영 비용(ADR-001 D6)은 decision driver로서 최종 ADR 판단에는 영향을 주지만, 이 문서가 정의하는 Stage 1 screening에서 후보를 제거하는 기준으로 사용하지 않는다.

---

# 8. Non-Goals

이 문서는 다음을 목표로 하지 않는다.

```
특정 embedding 모델 채택
특정 parser 채택
특정 chunk size / chunking 알고리즘 채택
특정 vector DB / search store 채택
P0 / C0 / S0의 실제 값 확정
자원 상한(VRAM/RAM/latency)의 구체적 수치 확정 (ADR-001 §4.3 소유)
question_type taxonomy 정의
v0.1 difficulty / challenge score 산식·bucket 기준 확정 및 실제 점수 산출
generation / answer 품질 평가
system EvidenceDecision threshold 결정
BM25 / Hybrid Search / Reranker protocol 정의 (Phase 2)
Run Manifest의 field-level schema 정의
```

---

# 9. Reproducibility

이 benchmark protocol의 실행 결과는 NFR-RE01(System-Architecture / NFR.md §12)이 요구하는 실험 구성 기록 대상이다.

```
Dataset Version (Golden Dataset version)
Document Corpus Version (corpus-scope.yaml corpus_version)
Chunking Strategy 및 Parameter        ← C0/C1..C3 실제 값, run manifest 소유
Embedding Model 및 Version            ← run manifest 소유
Retrieval 방식 / Top-k / K_max        ← S0 실제 값, K/K_max 실제 값, run manifest 소유
Runtime / Hardware                    ← run manifest 소유
```

이 문서는 위 항목의 **기록 요구사항이 어디서 오는지**(NFR-RE01)와 **어떤 stage에서 무엇이 고정되어야 하는지**(§5, §6)를 소유하되, 위 항목의 실제 값 자체는 소유하지 않는다. 실제 값의 기록 계약은 `run-manifest-spec.md`가 소유하고, 값 자체는 각 Run Manifest에 저장한다(§8 Non-Goals).

---

# 10. Decisions Owned by This Document (OQ4–OQ7)

이 절은 Retrieval Benchmark Plan의 고유 소유 범위 안에서 확정한 protocol 결정이다. 실제 run 값은 후속 Run Manifest spec과 개별 run manifest가 소유한다.

## OQ4. Stage 2→Stage 3 진출 후보 수 및 K 스윕 값

protocol 기본값은 `K = {1, 3, 5}`와 Stage 3 진출 상위 2개다. 2위 동률 후보는 모두 진출한다. protocol이 기본값과 비교 가능성 규칙을 소유하고, run manifest는 실제 값과 deviation 사유를 기록한다.

## OQ5. Quote Hit@K 매칭

Unicode NFC와 whitespace 축약·trim을 순서대로 적용한 뒤 exact substring으로 판정한다. fuzzy/semantic matching과 parser별 허용 오차는 적용하지 않는다. 세부 규칙은 §3.5.2가 소유한다.

## OQ6. Unanswerable item

v0.1 retrieval scoring에서 제외하고 별도 retrieval 진단 점수도 만들지 않는다. dataset 내 개수는 보고하되 후보 진출과 순위에는 사용하지 않는다. 향후 generation / EvidenceDecision 평가에서 다룬다.

## OQ7. Run-level Evaluability

§4.3은 Golden Dataset V7의 확장이 아니라 Retrieval Benchmark Plan이 소유하는 독립적인 run-level 규칙이다. parser 한계로 평가 불가능한 item은 miss가 아닌 exclusion으로 처리하고 그 수와 사유를 반드시 보고한다.

---

# 11. Cross-Document Resolutions (OQ1–OQ3)

이 절은 다른 canonical owner와 맞닿는 항목의 확정된 ownership resolution을 기록한다.

## OQ1. Difficulty / Challenge Score — RESOLVED

Difficulty / challenge score의 정의와 산출 규칙은 Retrieval Benchmark Plan이 소유한다. 실제 item별/aggregate 산출값은 Benchmark Result Artifact가 소유한다.

Golden Dataset은 score 계산의 원재료가 되는 canonical evidence semantics만 저장하고 difficulty/challenge 값을 저장하지 않는다. Run Manifest도 해당 결과값을 저장하지 않는다. 산식이 바뀌어도 Golden Dataset이나 Run Manifest version을 변경할 이유가 없으며, 결과 간 비교 가능성은 사용한 Benchmark Plan version과 Result Artifact로 구분한다.

이 resolution은 owner만 확정한다. 실제 scoring formula와 difficulty bucket threshold는 후속 authoring task이며 v0.1 benchmark의 필수 산출물이 아니다.

여기서 `Benchmark Result Artifact`는 `run-manifest-spec.md` §10의 `artifacts.result_path`가 가리키는 result artifact와 동일한 대상이다.

## OQ2. Stage 2의 P0/C0/S0 고정 시점 — RESOLVED

가능성 A를 채택한다. 이는 새 원칙이 아니라 ADR-003 §2.3이 S0에 대해 이미 정의한 "잠정 frozen baseline ≠ production 채택" 원칙을 P0/C0에 동일하게 적용한 것이다. 따라서 P0/C0/S0는 관련 ADR이 Accepted되기 전에도 run manifest에서 잠정 통제값으로 고정할 수 있다. ADR-002/ADR-003의 최종 결정은 Stage 3 실측 결과를 입력으로 한다.

## OQ3. S0의 재사용 범위 — RESOLVED

S0는 비교 가능한 benchmark series 단위로 고정한다. S0를 변경하면 새로운 series로 취급하며 서로 다른 series의 결과를 직접 순위 비교하지 않는다. Retrieval Benchmark Plan §5.3은 `benchmark_series`의 의미와 비교 규칙을 소유하고, Run Manifest Spec은 `benchmark_series_id`와 series 관련 실제 실행값의 기록 형식을 소유한다.

---

# Open Authoring Tasks

- [x] §3.1 K 스윕 값의 기본 세트 확정 (OQ4)
- [ ] §6.1 Stage 1 저비용 품질 프록시의 구체적 샘플/기준 작성
- [ ] §6.3 Stage 3 대안 chunking config 후보군 논의 (실제 값은 run manifest 소유)
- [x] §3.5.2 Quote 매칭 정규화 규칙 확정 (OQ5)
- [ ] pilot corpus 기반 dry-run으로 §4.3 evaluability 계산이 실제로 어떤 item을 배제하는지 확인
- [x] Run Manifest spec 초안 작성
- [x] OQ4~OQ7을 이 문서 소유 범위 안에서 확정 (§10)
- [x] OQ2를 ADR-003 §2.3 원칙의 유추 적용으로 해결 (§11)
- [x] OQ1 difficulty/challenge ownership과 저장 경계를 확정 (§11)
- [ ] difficulty/challenge scoring formula와 bucket 기준 정의 여부 결정
- [x] OQ3 benchmark series ownership과 기록 경계를 확정 (§11)
