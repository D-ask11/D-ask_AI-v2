# Phase 2 Hybrid Retrieval Benchmark Protocol

# 0. Status

```
Status: FROZEN (v1)
```

이 문서는 M4-4 Phase 2 benchmark의 **실행 전 고정 protocol**이다. 첫 canonical run 이후 이 문서의 어떤 byte를 바꾸더라도 새 version과 새 `benchmark_series_id`가 필요하며, 기존 run과 직접 비교하지 않는다(§12).

기록된 사실 한 가지: 이 protocol을 작성할 때 **Phase 1 Dense 결과(Stage 3 Kanana C0 artifact)는 이미 공개되어 있었고, Hybrid 결과는 없었다.** §10 판정 규칙과 §5 parameter는 Hybrid 결과를 보기 전에 고정했다.

---

# 1. Question and Scope

## 1.1 답하는 질문

```
동일한 P0 / C0 / Kanana / pilot-v0.1 corpus / Golden v1에서
Dense + BM25 + RRF (HYBRID)가 Dense-only (DENSE)보다
retrieval quality를 개선하는가,
그리고 그 개선이 추가 retrieval latency를 감수할 가치가 있는가?
```

## 1.2 비교 대상

| Label | `retrieval.method` | Pipeline |
|---|---|---|
| A | `DENSE` | query → Kanana embedding → S0-compatible exact cosine → document ranking (Phase 1 control) |
| B | `HYBRID` | query → Kanana embedding ∥ BM25 → RRF(document) → document ranking |

A와 B의 차이는 retrieval method 하나뿐이다. Reranker(`HYBRID_RERANK`)는 이 protocol의 대상이 아니다(§13).

## 1.3 이 protocol이 답하지 않는 것

- production-scale 최적 `candidate_depth` 또는 RRF `k`
- BM25 tokenizer / `k1` / `b`의 최적값
- Reranker 선정·효과, 최종 Phase 2 retrieval pipeline 확정
- generation / answer 품질, generation latency

---

# 2. Ownership and Consumed Contracts

이 문서는 Phase 2 method comparison의 stage 구조, 비교 조건, per-query 분류, 판정 규칙을 소유한다. 다음은 **참조만 하고 재정의하지 않는다.**

| 대상 | Owner | 이 문서에서의 사용 |
|---|---|---|
| `Sufficiency@K`, `Document Recall@K`, `MRR`, `Quote Hit@K` 정의, K 적용 layer, `Evaluable(item, run)` | `retrieval-benchmark-plan.md` (Phase 1, frozen) §3, §4 | 정의 그대로 사용 |
| Golden semantics (`evidence_groups`, answerability, hard negative, partial evidence) | `golden-dataset-spec.md` | 그대로 사용 |
| corpus membership, `topic_slug`, `supersedes` | `corpus-manifest-spec.md` | 진단 조회에만 사용 |
| Run Manifest 구조, `P2_METHOD_COMPARISON` stage 기록 형식, HYBRID 필드 | `run-manifest-spec.md` (v0.2) | 실행 기록 |
| Hybrid contract (ranking unit, fusion identity, `candidate_depth >= top_k`) | `docs/product/System-Architecture.md` §22.1 | 구현 계약 |
| warm latency 목표 (warm GPU retrieval p95 ≤ 100 ms) | `docs/adr/ADR-001-embedding-model.md` §4.5 owner decision | latency 수용 기준 (§10) |

Phase 1 Benchmark Plan은 hash로 고정된 provenance artifact이므로 **수정하지 않는다.** Phase 2 run은 다음 bytes를 참조한다.

```
docs/evaluation/retrieval-benchmark-plan.md
sha256 96936a902ddef93b20efc34fc9f1d206a9c5338e02887bd650a58b4704399d63
```

runner는 실행 전에 이 hash를 검증하고 불일치 시 중단한다.

---

# 3. Production Code Path

B는 benchmark 전용 구현을 쓰지 않는다. A와 B 모두 composition root의 `build_stack(Settings(retrieval_mode=...))`가 조립한 production 객체를 호출한다.

| 역할 | Production class |
|---|---|
| retrieval orchestration | `dask.ai.retrieval.service:RetrievalService` |
| dense leg / A의 search | `dask.infrastructure.search.in_memory_exact:InMemoryExactSearchIndex` |
| sparse leg | `dask.infrastructure.search.bm25:InMemoryBm25Index` |
| one-generation hybrid read | `dask.infrastructure.search.hybrid_read:PublicationHybridReader` |
| fusion | `dask.ai.retrieval.rrf:ReciprocalRankFusionPolicy` |
| parser / chunking | `dask.infrastructure.parsing.p0_compatible:P0CompatibleParser`, `dask.knowledge.chunking` (C0) |
| embedding | `dask.infrastructure.embedding.transformers_adapter:TransformersEmbeddingAdapter` |
| corpus load | `dask.composition_root.bootstrap:load_corpus_package`, `bootstrap_index` |

runner는 조립된 객체의 실제 type과 설정(mode, fusion id, candidate depth, 공유 publication cell, reranker 부재)을 실행 시 검사하고 결과 artifact에 기록한다.

Metric은 Phase 1과 **같은 구현 하나**(`scripts/stage2_metrics.py:evaluate`)로 계산한다. runner는 그 파일의 SHA-256이 Phase 1 reference artifact(§4)가 기록한 metric implementation hash와 같은지 검사한다. method별 metric 코드는 없다. retrieval strategy만 바뀌고 evaluation pipeline은 같다.

---

# 4. Frozen Controls

A와 B는 아래를 모두 공유한다. 하나라도 다르면 같은 series의 비교가 아니다.

| Control | 고정값 |
|---|---|
| Golden Dataset | `golden-v1`, `evaluation/datasets/golden-v1.jsonl`, sha256 `99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32` |
| Corpus | `pilot-v0.1`, `evaluation/corpus/pilot-v0.1/manifest.jsonl`, sha256 `43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4`, 7 documents (raw bytes는 corpus loader가 manifest SHA-256으로 재검증) |
| Parser | P0 (service P0-compatible parser) |
| Chunking | C0: 800 chars, overlap 0 |
| Chunk identity | 색인된 chunk의 `(chunk_id, document_id, content)`가 frozen C0 payload `evaluation/chunked/pilot-v0.1/c0/chunks/common.json` (sha256 `52ff06618d26f903d56d95a713a6f045d53986c568c47445a4a68afce21a53be`, 159 chunks)와 정확히 같아야 한다 |
| Embedding | `kakaocorp/kanana-nano-2.1b-embedding`, revision `32c1bcca1456e32614f23095f8489f2b2a6153f3` (ADR-001 Accepted). 실행 candidate config 전체(`asdict(candidate)`)가 Phase 1 reference artifact의 `candidate.config`와 JSON 값·타입까지 정확히 같아야 한다(기록된 `config_sha256` 재계산 포함). model load 전과 stack 조립 후 두 번 검사하며, ranking 일치로 대신하지 않는다 |
| Dense search | S0: exhaustive exact cosine, document max aggregation, score desc → `document_id` asc |
| K | `K = {1, 3, 5}` (Plan §3.1 기본값) |
| K_max | 7 (Phase 1 Stage 2/3와 같은 값, pilot의 전체 document domain) |
| Query set | Golden v1의 `Evaluable(item, run)` partition, `id` 오름차순. query text는 Golden `query` 그대로, `QueryContext(query, NO_CONTEXT)` (contextualization 없음) |
| Answerability | Plan §3.2.1, §4.3. unanswerable item(`evidence_groups == []`)은 분모에서 제외하고 개수만 보고 |
| Metadata filtering | 없음 (Plan §3.1.1과 같음) |
| Device / hardware | CUDA, ADR-001 §4.5 reference profile (RTX 4090 24 GiB class, single node). A와 B는 같은 machine에서 실행. 검사 기준은 §11.1 |
| Runtime | application runtime `.venv`, dependency lock `uv.lock`. A와 B는 같은 lock hash |
| Source revision | A와 B는 같은 full Git SHA에서 실행 |
| Process policy | method당 새 process 하나. 한 process에서 두 method를 실행하지 않는다 |

**Dense baseline preservation (fail-closed).** Phase 1 reference artifact:

```
evaluation/results/stage3-kanana-2-1b-c0-b3e914b1.json
sha256 86d17eb9a8d0bc9f040def44691dc8a288c88a33b50e39463d0cd6940e7338f8
```

A의 모든 evaluable item의 K_max document ranking은 이 artifact의 ranking과 같아야 한다. B의 dense leg ranking도 같아야 한다. 다르면 Phase 1 control이 이동한 것이므로 run은 비교에 사용하지 않는다(runner가 중단한다). 이것은 Phase 1 artifact를 수정하지 않고 읽기만 하는 검사다.

---

# 5. Fixed Hybrid Configuration

M4-2/M4-3의 provisional 값을 **그대로** 측정한다. 결과를 보고 바꾸지 않는다(§12).

| Parameter | 값 | 코드 상수 |
|---|---|---|
| BM25 `SCORING_ID` | `bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1` | `dask.infrastructure.search.bm25.SCORING_ID` |
| `TOKENIZER_ID` | `nfkc-casefold-word-hangul-bigram-v1` | `dask.infrastructure.search.tokenizer.TOKENIZER_ID` |
| BM25 `k1` | 1.2 | `BM25_K1` |
| BM25 `b` | 0.75 | `BM25_B` |
| `FUSION_ID` | `rrf-k=60` | `dask.ai.retrieval.rrf.FUSION_ID` |
| RRF `k` | 60 | `RRF_K` |
| `candidate_depth` | 20 | `DEFAULT_RETRIEVAL_CANDIDATE_DEPTH` |

runner는 위 값을 코드 상수와 대조하고 하나라도 다르면 실행하지 않는다. `candidate_depth (20) >= K_max (7)`이다.

---

# 6. Ranking Unit, K and candidate_depth

- 두 method 모두 **document ranking**을 산출한다(System-Architecture §22.1). metric은 document ranking만 소비하므로 Plan §3의 정의를 그대로 적용한다.
- A의 document score는 Plan §3.1.1(chunk cosine의 document max)이다.
- B의 document score는 두 leg document ranking의 RRF fused score다. Plan §3.1.1의 **score source만** 바뀌며, document 1회 등장, score desc → `document_id` Unicode asc 정렬 규칙은 같다. 이것은 metric 정의의 변경이 아니라 비교 대상(method)의 차이다.
- 각 item의 ranking은 `RetrievalService.retrieve(QueryContext, top_k=K_max)`의 evidence document 순서다. `top_K`는 이 ranking의 prefix다. runner는 측정 pass에서 `top_k ∈ K`로 받은 결과가 이 prefix와 같은지 검사한다.
- `candidate_depth`는 B에서 **각 leg가 가져오는 document 수와 fusion이 유지하는 수**다. evaluation `K`와 다르다. `K`는 최종 fused ranking에만 적용한다.
- MRR은 K_max = 7 ranking 위에서 계산한다(Plan §3.4).

## 6.1 Pilot corpus limitation

pilot-v0.1은 7 documents다. `candidate_depth = 20`에서:

- dense leg는 corpus 전체(7개)를 반환한다. 따라서 B의 fused ranking은 항상 7개 전체를 포함하며, dense leg가 어떤 문서를 **잘라내는** 효과는 이 benchmark에서 관찰되지 않는다.
- BM25 leg는 query term을 공유하는 문서만 반환하므로 7개보다 짧을 수 있다.
- 20 ≤ 61 < k + 2 = 62이므로 두 leg가 모두 반환한 문서는 한 leg만 반환한 문서보다 항상 위다(`docs/m2-service-baseline.md` §2.13).

이 benchmark는 **"현재 pilot corpus + Golden v1에서 RRF fusion이 Dense ranking을 어떻게 바꾸는가"**만 검증한다. `candidate_depth = 20`이나 `k = 60`이 production 규모에서 최적이라는 근거가 아니다.

---

# 7. Metrics

## 7.1 Quality

Plan §3의 metric role을 그대로 따른다.

| 역할 | Metric |
|---|---|
| Primary (product-fit) | `Sufficiency@1/3/5` |
| Secondary (discriminator) | `Document Recall@1/3/5` (macro, micro), `MRR` |
| Diagnostic | `Quote Hit@K` (frozen P0 parsed text 기준, Plan §3.5), slice, leg observation |

새 weighted score나 합성 점수를 만들지 않는다.

Quote Hit@K의 parsed text는 frozen P0 output `evaluation/parsed/pilot-v0.1/text/*.txt`를 사용한다. 색인 chunk가 frozen C0 payload와 일치해야 한다는 §4 조건이 이 text와 service parser의 일치를 간접적으로 보장한다.

## 7.2 Latency

`scripts/retrieval_latency.py`의 `retrieval-latency-v0.2` **warm protocol**을 그대로 적용한다.

| 항목 | 값 |
|---|---|
| query set | §4 query set, `id` 오름차순 |
| warm-up | 3 pass (기록하지 않음) |
| measured | 20 pass |
| timer | `time.perf_counter_ns` |
| CUDA sync | 측정 호출 직전·직후 `torch.cuda.synchronize()` (host-only NumPy/BM25/fusion 호출은 sync하지 않음) |
| percentile | nearest-rank, rank = ceil(p/100 · n), 1-based |
| outlier | 제거하지 않음, raw ns 보존 |
| gc / threads | service 기본값 |
| concurrency | 단일 process, 단일 request |

측정 boundary (각 boundary는 **별도 호출**로 측정하며 대표 boundary를 쪼개지 않는다):

| Boundary | A (DENSE) | B (HYBRID) |
|---|---|---|
| `query_embedding` | `embed_query(text)` | 같음 |
| `dense_search@k` | `InMemoryExactSearchIndex.search(vector, top_k=k)` | — |
| `legs_read` | — | `PublicationHybridReader.read(vector, text, top_k=candidate_depth)` |
| `sparse_leg` | — | `InMemoryBm25Index.search_generation(current, text, top_k=candidate_depth)` |
| `fusion` | — | `ReciprocalRankFusionPolicy.fuse(legs, limit=candidate_depth)` |
| **`retrieval@k`** (대표) | `RetrievalService.retrieve(QueryContext, top_k=k)` | 같음 |

pass 순서: query마다 `query_embedding` → method별 component boundary → `retrieval@k` (k = 1, 3, 5).

process 안의 phase 순서 (두 method 동일): model load → corpus load + indexing → first retrieval after ready (cold, 단일 관찰) → quality pass (item마다 `retrieve(top_k=K_max)` 1회, 품질 ranking 산출) → warm-up 3 pass → measured 20 pass → environment metadata 수집. quality pass가 warm-up 앞에 있다는 점만 v0.2와 다르며, 측정 pass에는 영향을 주지 않는 추가 예열이다.

대표 latency는 `retrieval@k`이며 p50, p95, mean, max를 보고한다. method의 latency 수용 판정은 K = 1/3/5 중 **최대 p95**를 사용한다(ADR-001 §4.5의 적용 방식과 같다). generation latency는 포함하지 않는다.

Cold observation(model load, indexing, first retrieval)은 단일 관찰값으로만 기록하고 비교 판정에 쓰지 않는다.

실행 순서: 같은 machine에서 A를 먼저, B를 다음에 실행한다. B는 `--after <A result>`로 A를 지정하고, 시작 시 A의 seal·method·source snapshot·environment guard를 검증한 뒤 A의 path·SHA-256·digest를 `execution.predecessor`에 기록한다. comparison은 이 기록이 실제 A 파일과 같은지로 순서를 확인한다(파일 시각은 쓰지 않는다). 다른 GPU compute process 정책은 §11.1이다.

---

# 8. Per-query Analysis

각 evaluable item에 대해 comparison artifact가 기록한다.

- A ranking, B ranking (K_max), B의 dense leg / sparse leg ranking과 leg score, fused score
- `S(item)` (sufficient evidence union), evidence group 구조, partial evidence, hard negatives
- first relevant rank (A, B)
- `Sufficiency@K`, recall hits@K (K = 1, 3, 5), reciprocal rank (A, B)
- first sufficient rank: `sufficient(top_K')`가 처음 참이 되는 최소 K' ≤ K_max (진단 관찰값, metric 아님)

## 8.1 WIN / TIE / LOSS / MIXED

item별 vector를 비교한다.

```
v(item) = (Sufficiency@1, Sufficiency@3, Sufficiency@5,
           recall_hits@1, recall_hits@3, recall_hits@5,
           reciprocal_rank)
```

| 분류 | 조건 (B vs A) |
|---|---|
| `WIN` | 모든 성분 B ≥ A, 적어도 하나 B > A |
| `TIE` | 모든 성분 같음 |
| `LOSS` | 모든 성분 B ≤ A, 적어도 하나 B < A |
| `MIXED` | 일부 성분 B > A, 일부 성분 B < A |

가중치나 합산 없이 Pareto dominance만 사용한다. `MIXED`를 WIN/LOSS에 억지로 넣지 않는다. 각 분류에는 어떤 성분이 바뀌었는지를 함께 기록한다.

---

# 9. Diagnostic Analysis

Plan §3.5.5에 따라 slice 결과는 **진단 신호**이며 판정의 독립 근거가 아니다. 12 evaluable item 규모에서 slice는 한 자릿수 표본이다.

## 9.1 Golden metadata slice

Golden schema에 실제 존재하는 field에서 파생한 값만 쓴다.

| Slice | 정의 |
|---|---|
| `question_type` | Golden `question_type` |
| `HAS_HARD_NEGATIVE` | `hard_negatives`가 비어 있지 않음 |
| `TEMPORAL_CONFLICT_PRESENT` | `temporal_conflict = true`인 hard negative가 하나 이상 |
| `HAS_PARTIAL_EVIDENCE` | `partial_evidence_items`가 비어 있지 않음 |
| `MULTI_DOCUMENT_GROUP` | 둘 이상의 문서를 요구하는 evidence group이 있음 |
| `MULTI_GROUP` | 둘 이상의 alternative evidence group |
| `evidence_form:<FORM>` | sufficient evidence item의 `evidence_form` |

lexical-exact / paraphrase 같은 label은 Golden에 **없으므로 slice를 만들지 않는다.** 결과를 보고 새 label을 붙이지도 않는다.

## 9.2 Lexical vs semantic (관찰, label 아님)

"BM25가 exact term에 유리, Dense가 paraphrase에 유리"는 가설이다. 이를 검증하는 데이터로 B run의 production leg 출력만 쓴다: item별 dense leg와 sparse leg의 first relevant rank, sparse leg 길이(term을 공유한 문서 수). 이는 관찰값이며 item에 lexical/semantic label을 부여하지 않는다.

## 9.3 Hard negative / temporal conflict regression

B가 exact lexical match 때문에 오래된 문서를 끌어올리는지 확인한다.

- Golden hard negative 각각의 rank (A, B), top-K 포함 여부, `S(item)`의 best rank보다 위에 있는지
- same-topic non-evidence document: `S(item)`과 같은 corpus `topic_slug`를 가지지만 `S(item)`에 없는 document의 rank (A, B). corpus manifest `supersedes`로 직접 대체된(후속판이 있는) 문서인지 표시한다.

aggregate가 좋아져도 hard negative 또는 superseded document가 상승하면 그대로 보고한다.

---

# 10. Pre-registered Decision Rule

판정은 aggregate와 per-query 결과에서 기계적으로 산출하고, 해석은 그 판정을 넘지 않는다.

## 10.1 Quality 판정

1. **Primary.** 모든 K ∈ {1, 3, 5}에서 `Sufficiency@K`를 비교한다.
   - `PRIMARY_IMPROVED`: 모든 K에서 B ≥ A, 적어도 한 K에서 B > A
   - `PRIMARY_REGRESSED`: 모든 K에서 B ≤ A, 적어도 한 K에서 B < A
   - `PRIMARY_MIXED`: 어떤 K에서는 B > A, 다른 K에서는 B < A
   - `PRIMARY_TIE`: 모든 K에서 같음 (ADR-001 §3의 quality tie 정의와 같음)
2. **Secondary** (`PRIMARY_TIE`일 때만 판정에 사용): `MRR`, `Document Recall@K` (macro, 모든 K).
   - `SECONDARY_IMPROVED` / `SECONDARY_REGRESSED` / `SECONDARY_MIXED` / `SECONDARY_TIE`를 같은 dominance 방식으로 판정한다.

## 10.2 Latency 판정

`LATENCY_ACCEPTABLE` ⇔ B의 warm `retrieval@k` p95 최대값(K = 1/3/5) ≤ 100 ms (ADR-001 §4.5 owner target). 이 benchmark가 새 latency 상한을 만들지 않는다.

## 10.3 Decision

| 조건 | Decision | 대응 case |
|---|---|---|
| `PRIMARY_IMPROVED`, 어떤 K에서도 `Sufficiency@K`가 B < A인 item 없음, `LATENCY_ACCEPTABLE` | `HYBRID SUPPORTED` | Case A |
| `PRIMARY_IMPROVED`이지만 `Sufficiency@K`가 나빠진 item이 있거나 latency 미수용 | `INCONCLUSIVE` | — |
| `PRIMARY_MIXED` | `INCONCLUSIVE` | — |
| `PRIMARY_TIE` + `SECONDARY_IMPROVED` | `INCONCLUSIVE` (discriminator만의 개선은 product success가 아니다, Plan §3) | — |
| `PRIMARY_TIE` + `SECONDARY_TIE` / `SECONDARY_MIXED` / `SECONDARY_REGRESSED` | `DENSE PREFERRED` (품질 이점 없이 비용만 추가) | Case B |
| `PRIMARY_REGRESSED` | `DENSE PREFERRED` (현재 Hybrid configuration 기각 후보, 원인 분석 필수) | Case C |

추가 규칙:

- 판정은 **Reranker 이전 단계**의 Dense vs Hybrid 비교 결론일 뿐이다. Phase 2 최종 retrieval pipeline을 확정하지 않는다(M4-5/M4-6).
- 1 item = 1/12 ≈ 8.33 percentage point다. 결과 문장은 "현재 Golden v1 / pilot-v0.1에서 X → Y"로만 쓰며 일반화하거나 통계적 유의성을 주장하지 않는다.
- metric 차이는 **percentage point(pp)**(비율의 절대 차 × 100), latency 차이는 ms와 상대 %로 표기하며 둘을 섞지 않는다.

## 10.4 Pre-run disclosure (Phase 1 결과에서 이미 알려진 사실)

Phase 1 reference artifact에서 Dense의 `Sufficiency@3 = Sufficiency@5 = 1.0`, `Sufficiency@1 = 10/12`, `MRR = 0.944`이다. `gd-002`의 유일한 evidence group은 두 문서를 요구하므로 어떤 method도 `Sufficiency@1`을 만족할 수 없다. 따라서 이 pilot에서 B가 A를 primary metric으로 이길 수 있는 여지는 `Sufficiency@1`의 한 item(`gd-004`)뿐이다. 이 ceiling은 결과 해석에 반드시 함께 보고한다.

---

# 11. Runs, Artifacts and Provenance

## 11.1 Canonical vs diagnostic

| 구분 | 조건 | 출력 |
|---|---|---|
| Canonical | §11.1.1~§11.1.3 모두 충족, §4/§5 모든 검사 통과, A와 B가 같은 revision·machine·lock | `evaluation/results/`의 result artifact + `evaluation/manifests/`의 Run Manifest |
| Diagnostic | 그 외 (dirty tree, smoke, bug 확인) | `evaluation/results/` **밖**에만 쓴다. `run_class = DIAGNOSTIC`. Run Manifest를 만들지 않는다 |

canonical run은 dirty working tree에서 실행하지 않는다. Run Manifest Spec §9.1의 dirty patch 기록 방식이 있지만 이 protocol은 그 예외를 쓰지 않는다. diagnostic 결과를 canonical로 옮기거나 이름을 바꾸어 재사용하지 않는다.

### 11.1.1 Source snapshot (시작과 발행 직전)

source snapshot = HEAD SHA + tracked(worktree vs index) diff + staged diff + untracked 파일(path와 bytes SHA-256). canonical run은 시작 snapshot이 clean이어야 하고, 계산이 끝난 뒤 **artifact를 쓰기 전에** snapshot을 다시 계산해 HEAD·tracked·staged·untracked가 모두 같아야 한다. 다르면 아무것도 쓰지 않고 실패한다.

snapshot에서 빠지는 것은 이 benchmark 자신의 출력으로 허용된 **untracked** 파일뿐이며, path component 단위로 정확히 다음 형태여야 한다(`*`는 `/`를 넘지 않는다).

```
evaluation/results/p2-*.json
evaluation/manifests/run-p2-*.yaml
```

tracked·staged 변경은 어느 경로든 제외하지 않는다. git ignore 대상 파일은 snapshot 범위 밖이다.

### 11.1.2 Reference environment

source of truth는 ADR-001 §4.5와, ADR-001 §4.4가 canonical로 등재한 Phase 1 latency artifact `evaluation/results/retrieval-latency-kanana-2-1b-cuda-009b592b.json` (sha256 `716f1a62f69fafedff5ad0b4a40d93f9cc8c5929f16757e7d4363707bbda148d`)의 environment다.

| 항목 | reference 대비 | A 대비 B |
|---|---|---|
| device | `cuda` exact | exact |
| GPU 목록(name, total memory; model load 전 nvidia-smi) | exact (`NVIDIA GeForce RTX 4090`, `24564 MiB`, 1개) | exact |
| 실제 사용 device 이름(torch) | exact | exact |
| host RAM | class: MemTotal을 8 GiB 단위로 올림한 값이 reference와 같음 (125.5 GiB → 128) | exact |
| driver·clock·power, Python, package, lock, thread 설정 | 고정하지 않음(정당하게 바뀔 수 있음), 기록 | exact |

canonical run은 reference와 다르면 실패한다. canonical comparison은 A/B 사이의 exact 항목이 하나라도 다르거나 어느 run이든 guard를 통과하지 못했으면 artifact를 만들지 않는다. `latency_comparable = false`로 기록하고 계속하는 것은 diagnostic comparison에서만 허용한다.

### 11.1.3 GPU compute process

ADR-001 §4.5 feasibility는 GPU를 embedding model 혼자 쓰는 standalone 조건이다. canonical run은 model load 전과 측정 종료 후 두 시점에 nvidia-smi로 compute process를 조회하고, 자기 process 외의 process가 있거나 조회할 수 없으면 실패한다.

## 11.2 Identity

```
benchmark_series_id   phase2-hybrid-series-001
stage                 P2_METHOD_COMPARISON
run_id                p2-dense-kanana-c0-{rev8}, p2-hybrid-kanana-c0-{rev8}
result                evaluation/results/{run_id}.json
comparison            evaluation/results/p2-comparison-{rev8}.json
manifest              evaluation/manifests/run-{run_id}.yaml
```

`{rev8}`은 실행 source revision의 앞 8자리다.

## 11.3 Artifact

- result artifact: deterministic JSON(key 정렬, `ensure_ascii=false`, 2-space indent, LF, 끝의 단일 LF, non-finite 금지). 기존 파일을 덮어쓰지 않는다. 파일 SHA-256은 최종 파일 bytes로 계산하고 artifact 안에 self-hash를 넣지 않는다.
- integrity seal (`scripts/phase2_integrity.py`, 모든 사용처가 공유): method result는 `schema_version = phase2-method-run-v1`, `computation_sha256`(computation의 canonical bytes), `payload_sha256`(자기 자신을 뺀 artifact 전체)을 가진다. comparison은 `schema_version = phase2-comparison-v1`과 `comparison_sha256`(자기 자신을 뺀 artifact 전체)을 가진다. 각 digest는 자기 필드를 포함하지 않으므로 자기참조가 아니다. 파일 bytes가 canonical serialization과 다르면 digest가 맞아도 거부한다.
- result에는 input identity, protocol identity, controls, hybrid configuration, production component 검사 결과, evaluability partition, ranking, metric, per-query 기록, latency raw sample과 요약, environment, provenance를 담는다.
- comparison artifact는 두 result의 path·파일 SHA-256·run_id·method·두 digest, source revision, config identity(protocol, Golden, corpus, series, candidate config, controls, 두 retrieval record의 digest)를 기록하고 §8~§10을 기록한다. comparison loader와 manifest emitter는 result를 쓰기 전에 seal을 검증한다.
- comparison 검증(`phase2_comparison --verify`)은 seal을 확인한 뒤 기록된 입력 파일에서 comparison 전체를 다시 계산해 정확히 같아야 한다. 따라서 수정 후 다시 seal한 comparison도 거부된다.
- Run Manifest는 result artifact에서 생성하고 `scripts/run_manifest.py`로 검증한다. P2 result의 seal과 manifest 필드의 일치는 Run Manifest Spec §10.2(RM11)가 검사한다.
- 최종 승인 gate는 `scripts/phase2_validate.py`다. Dense manifest, Hybrid manifest, comparison artifact가 같은 pair(result 파일·hash, run_id, method, source revision, protocol, Golden, corpus, series, controls, retrieval 설정)를 가리키는지 확인한다.

## 11.4 실패와 재실행

- infrastructure 실패(OOM, driver 오류 등)는 같은 구성·새 `run_id`로 재실행할 수 있으며 실패 run도 보고한다.
- 결과가 나쁘다는 이유로 재실행하지 않는다. 같은 구성의 canonical run이 둘 이상이면 모두 보고하고 하나를 골라 쓰지 않는다.

---

# 12. Change Control

- §4/§5의 값, §7 latency protocol, §8 분류, §10 판정 규칙을 바꾸면 새 protocol version과 새 series다.
- RRF `k`, `candidate_depth`, BM25 `k1`/`b`, tokenizer를 다른 값으로 돌리는 것은 **별도 tuning experiment**다. 이 series에 섞지 않으며, 이 series의 결과를 본 뒤 설정을 바꿔 재실행한 결과로 이 series를 대체하지 않는다.
- Golden Dataset, corpus, Phase 1 artifact, Phase 1 Benchmark Plan은 이 benchmark 결과에 맞추어 수정하지 않는다.

---

# 13. Non-Goals

```
Reranker 선정 / 구현 / HYBRID_RERANK
Query rewrite, HyDE, multi-query, query expansion
Vector DB 도입
tokenizer / BM25 k1·b / RRF k / candidate_depth tuning
Golden Dataset / corpus 변경
Dense baseline (P0 / C0 / Kanana / S0) 변경
generation / local LLM
```

---

# 14. Execution

```
# A, B: clean revision, application runtime, one process each, A first
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_runner \
    --method DENSE  --device cuda --canonical
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_runner \
    --method HYBRID --device cuda --canonical \
    --after evaluation/results/p2-dense-kanana-c0-{rev8}.json

# comparison (stdlib only)
.venv/bin/python -m scripts.phase2_comparison \
    --dense evaluation/results/p2-dense-kanana-c0-{rev8}.json \
    --hybrid evaluation/results/p2-hybrid-kanana-c0-{rev8}.json \
    --output evaluation/results/p2-comparison-{rev8}.json

# Run Manifest (evaluation runtime: YAML + JSON Schema)
.venv-stage1/bin/python -m scripts.phase2_manifest evaluation/results/p2-dense-kanana-c0-{rev8}.json
.venv-stage1/bin/python -m scripts.phase2_manifest evaluation/results/p2-hybrid-kanana-c0-{rev8}.json
.venv-stage1/bin/python -m scripts.run_manifest evaluation/manifests

# final pairing gate
.venv-stage1/bin/python -m scripts.phase2_validate \
    evaluation/manifests/run-p2-dense-kanana-c0-{rev8}.yaml \
    evaluation/manifests/run-p2-hybrid-kanana-c0-{rev8}.yaml \
    evaluation/results/p2-comparison-{rev8}.json
```

diagnostic run은 `--canonical` 대신 `--diagnostic-output <evaluation/results 밖의 경로>`를 쓴다.
