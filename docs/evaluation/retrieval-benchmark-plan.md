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
- chunk-level dense retrieval 결과를 document-level ranking으로 변환하는 규칙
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

### 3.1.1 Chunk-level Retrieval에서 Document-level Ranking으로 변환

Stage 2/3의 dense retrieval은 chunk score를 산출하지만, 이 문서의 metric은 document-level ranked result를 소비한다. 각 document의 score는 해당 document에 속한 indexed chunk의 최고 retrieval score로 정한다.

```
document_score(d) = max({chunk_score(c) | document_id(c) = d})
```

`chunk_score`는 클수록 더 relevant인 방향으로 정규화된 값이어야 한다. S0가 작을수록 가까운 distance를 반환하면 §6.1 Candidate encoding fairness와 같이 부호 또는 monotonic transform을 적용하고 실제 transform을 run manifest의 component `config`에 기록한다. 정규화 전 raw distance에 `max`를 적용해서는 안 된다.

`max`의 정의역은 일부 top-N chunk가 아니라 benchmark-eligible corpus의 모든 indexed chunk다. v0.1 Stage 2/3은 document ranking을 만들 때 chunk index를 exhaustive search하며, dedup 이전 chunk fetch depth를 별도 변수로 두지 않는다. Indexed chunk가 하나도 없는 document는 0점을 부여하지 않고 ranked result에서 제외하며, 제외된 document 수와 ID를 run result에 보고한다.

하나의 document는 ranked result에 정확히 한 번만 포함한다. Document ranking은 다음 순서로 정렬한다.

1. `document_score` descending
2. score가 같으면 `document_id` Unicode code point lexical ascending (locale collation 미적용)

`K`와 `K_max`는 이 deduplicated document ranking에 적용한다. 즉 `top-K`는 top-K chunk가 아니라 top-K document다.

Stage 2와 Stage 3은 query별 metadata filtering을 적용하지 않는다. `latest-only`, `topic_slug`, `target_academic_year`, `published_at`, `supersedes` filter를 자동으로 적용하지 않으며, protocol에 filter가 명시적으로 추가되기 전에는 전체 benchmark-eligible corpus(§4.1)를 candidate pool로 사용한다. 이러한 filter는 temporal/hard-negative candidate pool을 바꾸어 embedding 비교에 confound를 만들 수 있다. 따라서 이 benchmark 결과를 search store의 metadata filtering 능력에 대한 근거로 사용하지 않는다.

이 규칙은 가장 관련 있는 chunk signal을 document 대표값으로 사용하는 단순한 baseline이다. Mean aggregation은 document length와 chunk count의 영향을 강하게 받고, first-hit은 완전히 결정된 chunk ordering에서는 max와 같은 순위지만 chunk tie/order dependency를 숨길 수 있다. `document_id` tie-break는 store/runtime의 반환 순서가 최종 ranking을 바꾸지 않도록 한다.

이 tie-break는 결정적이지만 의미적으로 중립적이지는 않다. Pilot의 `academic-calendar` revision family에서는 lexical ascending이 오래된 revision을 먼저 두므로, K 경계의 동점 수와 해당 document ID를 run result에 보고한다. 또한 max aggregation은 chunk 수가 많은 document의 극값이 커질 기회를 늘린다. Stage 3에서 chunking config에 따라 document별 chunk 수가 달라지므로 rank reversal(§6.3)을 chunking 품질 차이만으로 해석하지 않는다.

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

Golden 후보 `gd-005`에는 서로 독립적인 singleton evidence group 두 개가 있어, 둘 중 하나만 검색되면 `Sufficiency@K = 1`이면서 `Document Recall@K = 1/2`가 되는 divergence 후보 구조가 존재한다. 다만 canonical JSON Schema 검증과 실제 benchmark run 실측은 아직 완료되지 않았다. 이 문서는 그 실측 여부와 무관하게 두 지표의 **정의**를 소유한다.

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

전체 corpus와 Golden Dataset을 인덱싱하는 Stage 2 전에, **실행 계약을 만족하지 못하거나 명백히 깨진 integration을 저비용으로 식별**한다. Stage 1의 quality proxy는 작은 표본에서 후보의 기본적인 한국어 질의-근거 정렬이 작동하는지 확인하는 smoke test이지, 후보를 순위화하거나 최종 embedding을 선택하는 축소판 Stage 2가 아니다.

Stage 1 대상은 ADR-001의 후보 등록 절차에 따라 실행 전에 선언된 embedding 후보 전체다. local/API 여부와 관계없이 동일한 project-specific 표본과 판정 규칙을 적용한다. 다만 local resource 검사는 local 후보에만 적용하고 API 후보에는 `N/A`로 기록한다. API 후보라는 이유만으로 탈락시키지 않는다.

### 후보 방법 비교

| 방법 | 측정 대상과 domain 직접성 | 비용 / 구현 복잡도 | 공정성 및 API/local 비교 | false elimination / Stage 2 중복 | pilot 적용성 |
|---|---|---|---|---|---|
| 외부 public benchmark(MTEB 등) 단독 | 일반 또는 한국어 retrieval 역량에 대한 사전 근거. 학교 문서, 현재 corpus, Golden semantics와의 직접성은 낮다 | 기존 결과 재사용 시 가장 낮음. 직접 재실행하면 task/version/prompt 차이를 통제해야 한다 | 동일 model revision과 inference configuration 결과만 비교 가능하다. 공개 결과가 없거나 API 모델을 재현하지 못하는 경우가 있어 후보별 증거량이 비대칭이다 | domain mismatch와 누락 결과 때문에 오탈락 위험이 높다. Stage 2 중복은 낮다 | 참고 자료로 가능하지만 단독 판정에는 부적합 |
| Golden 일부의 small retrieval | 실제 질의와 근거를 사용하므로 가장 직접적이다 | parser/chunk/index가 필요하면 비용과 구현 복잡도가 커진다 | 동일 P0/C0/S0가 없으면 embedding 외 변수가 섞인다. API/local에는 같은 입력을 줄 수 있다 | 표본이 작고 Stage 2와 구조가 겹쳐 오탈락 위험과 중복이 모두 크다 | 실제 P0/C0/S0를 아직 고르지 않는 현재 단계에는 단독 방식으로 부적합 |
| query-positive/query-negative similarity | 질의와 검증된 근거 quote의 기본 정렬 및 명백한 embedding 붕괴를 측정한다 | 인덱스 없이 embedding 호출과 similarity 계산만 필요해 낮음 | 모든 후보에 같은 텍스트를 사용하되, 후보가 공식적으로 요구하는 query/document prompt와 similarity를 사전 고정해야 한다. raw score scale은 후보 간 직접 비교하지 않는다 | 쉬운 negative와 small-n에 과적합될 수 있어 품질 탈락 기준으로 쓰면 위험하다. Stage 2 중복은 낮음 | quote가 있는 Golden item 범위에서 가능. hard-negative passage는 현재 canonical schema에 없으므로 임의 생성하지 않는다 |
| 조합 방식 | 외부 일반 근거, project-specific 정렬, operability를 서로 다른 증거로 분리한다 | 단일 similarity proxy보다 약간 높지만 full retrieval보다 낮음 | 공개 결과의 유무를 합격 조건으로 만들지 않고 project-specific 입력을 공통으로 고정할 수 있다 | 어느 한 small-n 점수도 독립 탈락 기준으로 쓰지 않아 오탈락을 줄이고 Stage 2의 순위 역할을 보존한다 | **채택** |

MTEB는 retrieval을 포함한 여러 embedding task와 언어별 task 선택을 제공하지만, 실행 시 model prompt/encode 설정과 task version도 결과에 영향을 준다. 따라서 공개 점수는 exact model/revision과 확인 가능한 실행 설정을 함께 기록할 수 있을 때만 보조 근거로 사용한다. 한국어 task 결과도 학교 행정 문서와 동일 domain이라는 뜻은 아니다. 공개 결과가 없거나 재현할 수 없는 후보는 `N/A`이며, 그 사실만으로 실패시키지 않는다.

참고: [MTEB repository](https://github.com/embeddings-benchmark/mteb), [MTEB evaluation usage](https://github.com/embeddings-benchmark/mteb/blob/main/docs/get_started/usage/running_the_evaluation.md), [Korean retrieval task example](https://github.com/embeddings-benchmark/mteb/blob/main/mteb/tasks/retrieval/kor/ko_strategy_qa.py)

### 채택 protocol: layered smoke screening

Stage 1은 다음 세 층을 순서대로 실행한다.

1. **Operability / embedding health**
   - 사전 선언한 candidate identifier, revision, query/document encoding 방식으로 실제 호출한다.
   - 모든 필수 입력에서 차원이 일관되고 값이 finite이며, cosine을 사용할 때 zero vector가 아닌지 확인한다.
   - 표본의 모든 출력 vector가 정확히 동일한 명백한 collapse가 없는지 확인한다.
   - local 후보는 실행 전에 확정된 resource hard constraint가 있을 때만 그 준수 여부를 검사한다. 상한이 아직 없으면 측정값만 기록하고 임의 기준을 만들지 않는다.
2. **Project-specific quote-passage proxy**
   - 아래 규칙으로 Golden Dataset에서 동결한 동일 표본을 모든 후보에 제공한다.
   - parser, chunker, search store를 사용하지 않고 query와 검증된 evidence quote만 embedding한다.
   - 작은 passage pool에서 relevant quote의 최초 rank와 query-positive/query-negative ordering을 진단한다.
3. **External evidence and operational observation**
   - exact model/revision에 대응하는 MTEB 등 public retrieval 결과가 있으면 별도 보조 근거로 기록한다.
   - 호출 성공률, retry, wall-clock latency, throughput, peak RAM/VRAM(local), API 오류와 가용성을 관찰한다. 서로 다른 hardware/runtime의 latency를 직접 순위 비교하지 않는다.

### Project-specific 표본 계약

표본은 candidate를 실행하기 전에 한 번 만들고 동결한다. candidate 결과를 본 뒤 item이나 negative를 추가·삭제해서는 안 된다.

#### 1. Eligible item

여기서 `eligible`은 §4.3의 `Evaluable(item, run)`과 다른 Stage 1 표본 기준이다. 검증된 quote의 존재를 추가로 요구하며, Stage 2/3의 evaluability 계산이나 partition에는 영향을 주지 않는다.

다음 조건을 모두 만족하는 Golden item만 표본 후보가 된다.

- canonical validation V1–V9를 통과한다.
- canonical derived property `answerable = true`, 즉 `evidence_groups.length > 0`이다.
- 최소 하나의 sufficient evidence item에 비어 있지 않은 검증된 `quote`가 있다.
- 해당 evidence reference가 현재 corpus manifest의 실제 문서로 resolve된다.

TABLE evidence처럼 canonical spec상 quote가 optional이고 실제 quote가 없는 경우에는 이 proxy에서만 제외 사유를 기록한다. Golden ground truth나 Stage 2 evaluability를 변경하지 않는다.

#### 2. Coverage tag와 deterministic selection

각 eligible item에 다음 관찰 가능한 tag를 붙인다.

- sufficient evidence 문서의 `topic_slug`
- quote가 있는 sufficient evidence의 `evidence_form` (`PROSE`, `TABLE`, `LIST` 중 현재 존재하는 값)
- canonical hard negative에 `temporal_conflict = true`가 하나라도 있으면 `TEMPORAL_CONFLICT_PRESENT`
- 하나의 sufficient group이 둘 이상의 문서를 요구하면 `MULTI_DOCUMENT_GROUP`
- 둘 이상의 alternative sufficient group이 있으면 `MULTI_GROUP`

현재 eligible pool에 실제 존재하는 tag의 합집합을 coverage universe로 삼는다. 아직 존재하지 않는 tag를 채우기 위해 item을 만들거나 metadata를 추측하지 않는다.

다음 greedy rule로 **관찰된 tag를 모두 덮는 최소 지향 표본**을 만든다.

1. 아직 덮이지 않은 tag를 가장 많이 덮는 item을 선택한다.
2. 동률이면 canonical GoldenItem `id`의 오름차순으로 선택한다.
3. 관찰된 tag가 모두 덮일 때까지 반복한다.

이는 특정 고정 개수나 근거 없는 비율을 만들지 않으면서 현재 작은 dataset의 다양성을 보존하기 위한 규칙이다. Golden Dataset version이나 내용이 바뀌면 표본을 다시 산출하고 새 sample identity/hash로 기록한다. 동일 benchmark series 안의 candidate에는 동일 표본 byte identity를 사용한다.

#### 3. Passage pool과 negative

- 선택된 item의 모든 sufficient group에서, 실제 `quote`가 있는 evidence item을 `(GoldenItem.id, evidence_group_index, evidence_item_index, document_id, quote)` passage로 만든다. 배열 index는 동결된 Golden Dataset bytes의 순서를 따른다.
- 한 query의 relevant passage는 자기 sufficient group에서 나온 passage다. 이는 Stage 1 passage proxy의 relevance일 뿐이며 Golden Dataset의 group-level sufficiency 정의를 대체하지 않는다.
- negative 후보는 다른 selected item의 passage 중, query의 relevant 문서 topic과 `topic_slug`가 겹치지 않는 passage로만 구성한다.
- query별 비교 pool은 그 query의 relevant passage와 위 적격 negative만으로 구성한다. 다른 item의 same-topic passage는 관련성 미라벨 가능성이 있으므로 rank 계산에서도 제외한다.
- 적격 negative가 없으면 해당 query의 negative-based 측정은 `N/A`로 기록한다.
- canonical hard negative에는 검증된 passage text가 없으므로 document title이나 임의 발췌를 negative text로 대신 만들지 않는다. 후속 canonical fixture가 제공되기 전까지 hard negative는 coverage tag에만 반영한다.

#### 4. Candidate encoding fairness

- query와 passage 원문은 모든 후보에 byte-identical하게 제공한다.
- retrieval용 query/document prefix, instruction, pooling, normalization, similarity function처럼 모델이 공식적으로 요구하는 설정은 candidate registration 때 미리 선언하고 그대로 사용한다.
- sample 결과를 본 뒤 candidate별 prompt나 truncation을 튜닝하지 않는다. 설정을 바꾸면 새 run으로 기록한다.
- batching, API transport, device는 달라도 되지만 semantic encoding 설정과 결과 재현에 필요한 값은 Run Manifest에 기록한다.
- 서로 다른 모델의 raw cosine/dot-product 크기나 margin 크기는 공통 척도로 간주하지 않는다.
- candidate의 공식 similarity가 distance처럼 작은 값이 더 좋은 형식이면 기록 시 부호 또는 monotonic transform을 적용해 "클수록 더 relevant"인 score로 정규화하고 transform을 함께 기록한다.

### Quality proxy 산출값

각 query에 대해 다음 진단값을 기록한다.

- `first_relevant_rank`: query별 비교 pool의 최종 total order에서 첫 positive passage의 **1-based rank**. 적격 negative가 없으면 기존대로 `N/A`
- `positive_score`: relevant passage 중 최고 similarity
- `negative_score`: 적격 negative 중 최고 similarity. 없으면 `N/A`
- `pair_margin = positive_score - negative_score`: 같은 후보 안에서만 해석
- `pair_ordered = (pair_margin > 0)`: 적격 negative가 있을 때만 계산

Passage total order는 **score descending**, exact score tie일 때만 **canonical passage identity lexical ascending**이다. epsilon tie나 stable input order에 의존하지 않는다. 정렬 전에 score를 반올림하지 않으며 non-finite score는 유효한 결과가 아니다. 동점에서 rank가 앞서더라도 `pair_margin = 0`, `pair_ordered = false`다.

여기서 identity는 위 §6.1.3의 기존 passage tuple을 동결된 source Golden SHA-256 아래에서 resolve하는 locator `[GoldenItem.id, evidence_group_index, evidence_item_index, document_id]`다. 두 index는 0-based이며 원래 Golden 배열 위치를 유지한다. 이 locator는 quote까지 유일하게 결정하므로 별도 ID를 생성하지 않는다. lexical key는 locator의 compact JSON(`ensure_ascii=false`, separator `,`/`:`, 공백 없음) 문자열이며 Unicode code-point 오름차순으로 비교한다. 따라서 index의 문자열 표현도 이 명시적 lexical order를 따른다. source Golden hash 또는 locator가 없거나 resolve가 모호하면 중단한다. 결과에는 query/quote 원문을 중복 저장하지 않는다.

aggregate에는 evaluable query 수, 각 exclusion/`N/A` 사유, first-relevant-rank 분포, pair-ordered count/rate, pair-margin 분포를 기술적으로 보고한다. 이를 `Sufficiency@K`, `Recall@K`, `MRR`로 부르지 않는다. 이 proxy는 quote passage의 기본 정렬만 보고 group-level sufficiency나 full-corpus retrieval을 측정하지 않기 때문이다.

small-n 결과, 개별 topic/evidence-form slice, public benchmark score, raw similarity 또는 latency는 각각 독립적인 품질 탈락 기준이 아니다. v0.1에서는 quality ranking이나 numeric quality threshold를 두지 않는다.

### 판정과 Stage 2 진출

Stage 1 결과는 다음 중 하나다.

- `PASS`: 필수 operability/health 검사를 완료했고 확인된 hard constraint를 위반하지 않았다.
- `BLOCKED`: 일시적 API 장애, 권한/credential 부재, 필수 sample artifact 부재 등으로 판정 증거를 완성하지 못했다. 탈락으로 집계하지 않고 원인 해소 후 재실행한다.
- `FAIL`: 재현 가능한 호출 불가, 비정상 차원, non-finite 출력, cosine 계산이 필요한 입력의 zero vector, 표본 전체의 exact vector collapse 또는 실행 전에 확정된 hard constraint 위반처럼 객관적인 operability/health 실패가 확인됐다.

transient failure는 문서화된 retry 뒤에도 판정할 수 없으면 `BLOCKED`이지 영구 `FAIL`이 아니다. 낮은 proxy score, public result 부재, API 후보의 local-resource `N/A`, hardware가 다른 latency 차이만으로는 `FAIL` 처리하지 않는다.

Stage 2에는 `PASS` 후보 **전체**를 넘긴다. Stage 1에서 top-N을 만들지 않으므로 동률이나 근소한 차이에 대한 탈락 규칙도 없다. `BLOCKED` 후보는 해결 또는 명시적 후보 철회 전까지 미판정으로 남긴다. 최종 embedding 선택과 후보 순위는 Stage 1 결과만으로 수행할 수 없으며, 동일 P0/C0/S0의 Stage 2와 Stage 3 결과를 따라야 한다.

### 기록 계약

- Run Manifest는 실제 candidate identifier/revision, query/document encoding 설정, hardware/runtime, 호출 설정과 `artifacts.result_path`를 기록한다.
- Stage 1 result artifact는 frozen sample의 item/passage identity와 byte hash, Golden/corpus identity, per-query proxy 값, aggregate, public evidence의 source/task/version/config/date, operability/resource/latency 관찰, retry 기록, `PASS`/`BLOCKED`/`FAIL`과 근거를 기록한다.
- 공개 결과를 직접 재실행하지 않고 인용했다면 measured result와 섞지 않고 `external_observation`으로 구분한다.
- 최소 Stage 1 result schema와 serialization/validation 계약은 [Run Manifest Spec §10.1](run-manifest-spec.md#101-stage-1-result-contract-v1)이 소유한다. metric 의미와 판정 기준은 이 절을 따른다.

이 설계는 parser/chunker/store를 사용하지 않아 P0/C0/S0를 선택하지 않는다. 또한 full corpus, group-level sufficiency, K sweep과 embedding 순위화를 수행하지 않으므로 Stage 2/3의 역할을 침범하지 않는다.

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

# 10. Decisions Owned by This Document (OQ4–OQ8)

이 절은 Retrieval Benchmark Plan의 고유 소유 범위 안에서 확정한 protocol 결정이다. 실제 run 값은 후속 Run Manifest spec과 개별 run manifest가 소유한다.

## OQ4. Stage 2→Stage 3 진출 후보 수 및 K 스윕 값

protocol 기본값은 `K = {1, 3, 5}`와 Stage 3 진출 상위 2개다. 2위 동률 후보는 모두 진출한다. protocol이 기본값과 비교 가능성 규칙을 소유하고, run manifest는 실제 값과 deviation 사유를 기록한다.

## OQ5. Quote Hit@K 매칭

Unicode NFC와 whitespace 축약·trim을 순서대로 적용한 뒤 exact substring으로 판정한다. fuzzy/semantic matching과 parser별 허용 오차는 적용하지 않는다. 세부 규칙은 §3.5.2가 소유한다.

## OQ6. Unanswerable item

v0.1 retrieval scoring에서 제외하고 별도 retrieval 진단 점수도 만들지 않는다. dataset 내 개수는 보고하되 후보 진출과 순위에는 사용하지 않는다. 향후 generation / EvidenceDecision 평가에서 다룬다.

## OQ7. Run-level Evaluability

§4.3은 Golden Dataset V7의 확장이 아니라 Retrieval Benchmark Plan이 소유하는 독립적인 run-level 규칙이다. parser 한계로 평가 불가능한 item은 miss가 아닌 exclusion으로 처리하고 그 수와 사유를 반드시 보고한다.

## OQ8. Chunk-to-Document Ranking

Chunk-level dense retrieval 결과는 §3.1.1에 따라 모든 indexed chunk를 exhaustive search하고, 클수록 relevant인 방향으로 정규화한 score를 document별 max로 집계한다. Document를 deduplicate한 뒤 score descending, `document_id` Unicode code point lexical ascending으로 정렬한다. `K`/`K_max`는 이 document ranking에 적용하며 Stage 2/3에는 query별 metadata filtering을 적용하지 않는다. 이 benchmark 결과는 search store의 metadata filtering 능력에 대한 근거가 아니다.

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
- [x] §6.1 Stage 1 저비용 품질 프록시의 구체적 샘플/기준 작성
- [x] Golden Dataset v1 확정 후 §6.1 deterministic rule로 Stage 1 sample artifact 생성 및 validator/result fixture 작성
- [x] Stage 1 result artifact schema에서 sample identity/hash, proxy, external observation, PASS/BLOCKED/FAIL 근거를 강제 (Run Manifest Spec §10.1)
- [ ] Stage 1 numeric quality threshold 도입 필요성을 Stage 2 실측으로 calibration (v0.1은 threshold 없음)
- [ ] §6.3 Stage 3 대안 chunking config 후보군 논의 (실제 값은 run manifest 소유)
- [x] §3.5.2 Quote 매칭 정규화 규칙 확정 (OQ5)
- [ ] pilot corpus 기반 dry-run으로 §4.3 evaluability 계산이 실제로 어떤 item을 배제하는지 확인
- [x] Run Manifest spec 초안 작성
- [x] OQ4~OQ8을 이 문서 소유 범위 안에서 확정 (§10)
- [x] OQ2를 ADR-003 §2.3 원칙의 유추 적용으로 해결 (§11)
- [x] OQ1 difficulty/challenge ownership과 저장 경계를 확정 (§11)
- [ ] difficulty/challenge scoring formula와 bucket 기준 정의 여부 결정
- [x] OQ3 benchmark series ownership과 기록 경계를 확정 (§11)
