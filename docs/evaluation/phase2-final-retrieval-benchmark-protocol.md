# Phase 2 Final Retrieval Benchmark Protocol

# 0. Status

```
Status: FROZEN (v1)
```

이 문서는 M4-7 Phase 2 final retrieval benchmark의 **실행 전에 고정하는 protocol**이다. canonical run은 `Status`가 `FROZEN`일 때만 실행한다. runner, comparison, manifest emitter, 최종 validator는 `Status`가 `FROZEN`이 아니면 canonical 산출물을 만들거나 승인하지 않는다(§11.5, §12). 이를 우회하는 option은 없다. `Status`를 `FROZEN`으로 바꾸는 절차는 §14이다.

이 문서는 owner가 확정한 세 결정을 담고 있다: 3-way 결론 합성(§9.2), 100 ms target의 세 method 동일 적용(§9.1), 실패 시 FULL 재실행만 허용(§13).

기록된 사실: 이 protocol을 작성할 때 **이미 공개된 결과가 있었다.** 아래 둘이다. §9 판정 규칙과 §4~§6 parameter는 M4-7 결과가 없는 상태에서, M4-4 판정 구조를 그대로 일반화해 고정했다. 새 threshold는 만들지 않았다.

- M4-4 canonical (Dense vs Hybrid, source revision `7354723504b13838e8a62aaa9ae5f62f43cd73e5`): `Sufficiency@1` Dense 10/12 (0.8333), Hybrid 9/12 (0.75). `Sufficiency@3 = @5 = 1.0`. MRR Dense 0.9444, Hybrid 0.9167. 판정 `DENSE PREFERRED` (`PRIMARY_REGRESSED`). Hybrid가 후퇴한 item은 `gd-003`이다. 이 숫자는 M4-7 입력이 아니다(§4.1).
- M4-5 smoke (9 item, non-canonical): 선택된 reranker가 Hybrid 후보 위에서 top-1 관련 문서를 7에서 6으로 낮췄다. 손실은 모두 passage에 버전 정보가 없는 학사일정 item에서 나왔다(M4-5 §13). 이 smoke는 품질 근거가 아니며 M4-7 조건을 바꾸지 않았다.

---

# 1. Question and Scope

## 1.1 답하는 질문

```
동일한 P0 / C0 / Kanana / pilot-v0.1 corpus / Golden v1에서
  A. Dense                           (DENSE)
  B. Dense + BM25 + RRF              (HYBRID)
  C. Dense + BM25 + RRF + BGE rerank (HYBRID_RERANK)
중 어느 pipeline이 retrieval quality를 가장 잘 개선하며,
그 개선이 추가 retrieval latency를 감수할 가치가 있는가?
```

## 1.2 비교 대상

| Label | `retrieval.method` | Pipeline |
|---|---|---|
| A | `DENSE` | query → Kanana embedding → S0-compatible exact cosine → document ranking (Phase 1 control) |
| B | `HYBRID` | query → Kanana embedding ∥ BM25 → RRF(document) → document ranking |
| C | `HYBRID_RERANK` | B의 fused `candidate_depth` documents → BGE reranker(query, 대표 passage) → reranker score 순 document ranking |

A, B, C는 pipeline 단계의 포함 관계다(A ⊂ B ⊂ C). 이 순서가 §9 판정의 "simple → complex" 순서이며 §10 실행 순서다.

## 1.3 M4-7과 M4-8의 소유권

| 단계 | 소유 | 산출 |
|---|---|---|
| M4-7 (이 문서) | **측정과 비교** | 세 method의 canonical 측정값과 §9 규칙의 기계적 결론 (`*_BEST_MEASURED` 또는 `INCONCLUSIVE`) |
| M4-8 | **최종 retrieval pipeline 결정** | production default 채택, ADR, `retrieval_mode` 기본값 |

M4-7은 ADR, production default, `Settings.retrieval_mode`를 바꾸지 않는다. comparison의 결론은 "이 protocol 아래 Golden v1 / pilot-v0.1에서 X가 가장 좋게 측정되었다"까지이며, 채택 문장은 쓰지 않는다. comparison artifact가 이 범위를 기록한다(`decision.scope`).

## 1.4 이 protocol이 답하지 않는 것

- production-scale 최적 `candidate_depth`, RRF `k`, BM25 tokenizer / `k1` / `b`, reranker 선택, reranker `max_pair_tokens`
- 학사일정 개정판 사이의 버전 판별(§6.3). 측정하되 고치지 않는다
- generation / answer 품질, generation latency
- 통계적 유의성. 12 evaluable item에서는 유의성 검정을 하지 않는다(§9.5)

---

# 2. Ownership and Consumed Contracts

이 문서는 final comparison의 비교 조건, 판정 규칙, 실행 순서, 실패 정책, **protocol-frozen expected value**(§5)를 소유한다. 다음은 **참조만 하고 재정의하지 않는다.**

| 대상 | Owner | 이 문서에서의 사용 |
|---|---|---|
| `Sufficiency@K`, `Document Recall@K`, `MRR`, `Quote Hit@K` 정의, K 적용 layer, `Evaluable(item, run)` | `retrieval-benchmark-plan.md` (Phase 1, frozen, hash-pinned) §3, §4 | 정의 그대로 사용 |
| Golden semantics | `golden-dataset-spec.md` | 그대로 사용 |
| corpus membership, `topic_slug`, `supersedes` | `corpus-manifest-spec.md` | 진단 조회에만 사용 |
| Run Manifest 구조, v0.3 stage / method / reranker 기록 형식, RM-series | `run-manifest-spec.md` (v0.3) | 실행 기록. spec은 구조만, expected value는 이 문서 §5 |
| Hybrid / reranker 구현 계약 (ranking unit, fusion identity, port는 score만, 정렬·tie-break·truncation은 AI, 최종 stage score) | `docs/product/System-Architecture.md` §22.1 | 구현 계약 |
| reranker 구현 선택 (model / revision / device / dtype / sequence budget / 실패 경계) | `docs/m2-service-baseline.md` §2.15 | §5.2의 expected value 출처 |
| warm latency 목표 (warm GPU retrieval p95 ≤ 100 ms) | `docs/adr/ADR-001-embedding-model.md` §4.5 owner decision | latency 수용 기준 (§9.1) |
| Dense vs Hybrid 비교 조건과 판정 구조 | `phase2-hybrid-benchmark-protocol.md` (M4-4, FROZEN v1) | §8, §9가 **같은 구조를 일반화**한다. 이 문서는 M4-4 protocol을 수정하지 않는다 |
| reranker 후보 선정 근거 | `m4-5-reranker-candidate-selection.md` | 복제하지 않는다. 선택된 model만 §5.2에 고정한다 |
| reranker 통합 기록 | `m4-6-reranker-integration.md` | 복제하지 않는다 |

`phase2-hybrid-benchmark-protocol.md`의 `P2_METHOD_COMPARISON` stage, `phase2-method-run-v1` / `phase2-comparison-v1` schema, `phase2-hybrid-series-001`은 M4-4 Dense vs Hybrid 비교용으로 의미가 고정되어 있다. M4-7은 이를 재사용하지 않고 새 stage `P2_FINAL_RETRIEVAL_COMPARISON`, 새 schema, 새 series를 쓴다(§11.2).

Phase 1 Benchmark Plan은 hash로 고정된 provenance artifact이므로 수정하지 않는다. 모든 final run은 다음 bytes를 참조하며, 불일치 시 중단한다.

```
docs/evaluation/retrieval-benchmark-plan.md
sha256 96936a902ddef93b20efc34fc9f1d206a9c5338e02887bd650a58b4704399d63
```

---

# 3. Production Code Path

세 method 모두 benchmark 전용 구현을 쓰지 않는다. composition root의 `build_stack(Settings(retrieval_mode=...))`가 조립한 production 객체를 호출한다.

| 역할 | Production class |
|---|---|
| retrieval orchestration | `dask.ai.retrieval.service:RetrievalService` |
| dense leg / A의 search | `dask.infrastructure.search.in_memory_exact:InMemoryExactSearchIndex` |
| sparse leg | `dask.infrastructure.search.bm25:InMemoryBm25Index` |
| one-generation hybrid read | `dask.infrastructure.search.hybrid_read:PublicationHybridReader` |
| fusion | `dask.ai.retrieval.rrf:ReciprocalRankFusionPolicy` |
| reranker (C만) | `dask.infrastructure.reranking.transformers_bge:TransformersBgeReranker`, `build_reranker`가 load. `build_stack(reranker=...)`의 주입 지점에 §11.5의 pass-through 관찰자(`RecordingReranker`)를 끼운다 |
| parser / chunking | `dask.infrastructure.parsing.p0_compatible:P0CompatibleParser`, `dask.knowledge.chunking` (C0) |
| embedding | `dask.infrastructure.embedding.transformers_adapter:TransformersEmbeddingAdapter` |
| corpus load | `dask.composition_root.bootstrap:load_corpus_package`, `bootstrap_index` |

runner는 조립된 객체의 실제 type과 설정(mode, fusion id, candidate depth, 공유 publication cell, **reranker의 유무와 class**)을 실행 시 검사해 결과 artifact에 기록한다. A에는 sparse index, fusion, reranker가 없어야 하고, B에는 reranker가 없어야 하며, C에는 `TransformersBgeReranker`가 있어야 한다.

Metric은 Phase 1과 **같은 구현 하나**(`scripts/stage2_metrics.py:evaluate`)로 계산한다. runner는 그 파일의 SHA-256이 Phase 1 reference artifact가 기록한 metric implementation hash와 같은지 검사한다. method별 metric 코드는 없다.

---

# 4. Frozen Controls

세 method는 아래를 모두 공유한다. 하나라도 다르면 같은 series의 비교가 아니다. 아래 값은 M4-4 canonical artifact(`evaluation/results/p2-hybrid-kanana-c0-73547235.json`)에 기록된 값과 같음을 `tests/test_phase2_final.py`가 확인한다.

| Control | 고정값 |
|---|---|
| Golden Dataset | `golden-v1`, `evaluation/datasets/golden-v1.jsonl`, sha256 `99367b50f15d7d6315a26a0bafc49fa38e4927d39393dc1d27ddbc71bb908a32` |
| Corpus | `pilot-v0.1`, `evaluation/corpus/pilot-v0.1/manifest.jsonl`, sha256 `43a8d21ae997287a1125c9964c621d4135233c63a0ed5e0f73d10aea1a734cf4`, 7 documents |
| Parser | P0 (service P0-compatible parser) |
| Chunking | C0: 800 chars, overlap 0 |
| Chunk identity | 색인된 chunk의 `(chunk_id, document_id, content)`가 frozen C0 payload `evaluation/chunked/pilot-v0.1/c0/chunks/common.json` (sha256 `52ff06618d26f903d56d95a713a6f045d53986c568c47445a4a68afce21a53be`, 159 chunks)와 정확히 같아야 한다 |
| Embedding | `kakaocorp/kanana-nano-2.1b-embedding`, revision `32c1bcca1456e32614f23095f8489f2b2a6153f3`. 실행 candidate config 전체가 Phase 1 reference artifact의 `candidate.config`와 JSON 값·타입까지 같아야 한다(config SHA-256 `b54254d945823a06649168be5a9073a0228009b7d250113ad916e46156d8c541`) |
| Dense search | S0: exhaustive exact cosine, document max aggregation, score desc → `document_id` asc |
| K | `K = {1, 3, 5}` |
| K_max | 7 (pilot의 전체 document domain) |
| Query set | Golden v1의 `Evaluable(item, run)` partition, `id` 오름차순. query text는 Golden `query` 그대로, `QueryContext(query, NO_CONTEXT)`. 이 partition은 12 item이고 3 item(`gd-010`, `gd-011`, `gd-014`, 모두 `UNANSWERABLE`)이 제외된다 |
| Answerability | Plan §3.2.1, §4.3. unanswerable item은 분모에서 제외하고 개수만 보고 |
| Metadata filtering | 없음 |
| Device / hardware | CUDA, ADR-001 §4.5 reference profile (RTX 4090 24 GiB class, single node). 세 method는 같은 machine에서 실행. 검사는 §11.2 |
| Runtime | application runtime `.venv`, dependency lock `uv.lock`. 세 method는 같은 lock hash |
| Source revision | 세 method는 같은 full Git SHA에서 실행 |
| Process policy | method당 새 process 하나. 한 process에서 두 method를 실행하지 않는다 |

**Dense baseline preservation (fail-closed).** Phase 1 reference artifact `evaluation/results/stage3-kanana-2-1b-c0-b3e914b1.json` (sha256 `86d17eb9a8d0bc9f040def44691dc8a288c88a33b50e39463d0cd6940e7338f8`)에 대해, A의 K_max document ranking, **B와 C의 dense leg ranking**이 모든 evaluable item에서 같아야 한다. 같지 않으면 run을 비교에 쓰지 않는다. 추가로 C가 rerank한 후보(fused 순서·chunk·fused score)는 같은 series B의 최종 ranking과 같아야 하고, B와 C의 sparse leg ranking은 같아야 한다. comparison이 이를 검사한다.

## 4.1 Source revision과 M4-4 artifact 재사용 금지

세 method는 **같은 새 clean `main` SHA에서 모두 새로 실행한다.** M4-4 canonical Dense / Hybrid artifact를 M4-7 입력으로 쓰지 않고, 그 숫자를 옮겨 쓰지 않는다.

근거: (1) 이 protocol은 세 run이 같은 source revision, 같은 source snapshot, 같은 machine·runtime을 가질 것을 요구한다(§4, §11). M4-4 artifact의 revision은 `7354723`이고 M4-6이 production wiring과 config를 바꾼 뒤의 revision이 아니다. (2) comparison은 세 run의 source snapshot byte 동일성과 predecessor chain을 검사하므로, 다른 시점의 artifact는 구조상 입력이 될 수 없다. (3) M4-6은 Dense / Hybrid 경로가 불변이라고 smoke로 확인했지만, 그것은 canonical 측정이 아니다.

M4-4 artifact는 historical canonical evidence로 byte 그대로 보존한다. 이 protocol은 그 파일을 수정·이동·재봉인하지 않는다.

---

# 5. Fixed Configuration

결과를 보고 바꾸지 않는다(§14). 아래 값은 코드 상수 또는 production adapter 상수와 대조하고, 하나라도 다르면 runner는 실행하지 않으며 `verify_run`은 canonical artifact를 거부한다(`scripts/phase2_final_integrity.py`의 `FROZEN_*`).

## 5.1 Hybrid (B, C)

| Parameter | 값 | 코드 상수 |
|---|---|---|
| BM25 `SCORING_ID` | `bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1` | `dask.infrastructure.search.bm25.SCORING_ID` |
| `TOKENIZER_ID` | `nfkc-casefold-word-hangul-bigram-v1` | `dask.infrastructure.search.tokenizer.TOKENIZER_ID` |
| BM25 `k1` / `b` | 1.2 / 0.75 | `BM25_K1`, `BM25_B` |
| `FUSION_ID` | `rrf-k=60` | `dask.ai.retrieval.rrf.FUSION_ID` |
| RRF `k` | 60 | `RRF_K` |
| `candidate_depth` | 20 | `DEFAULT_RETRIEVAL_CANDIDATE_DEPTH` |

`candidate_depth (20) >= K_max (7)`이다. B와 C는 `candidate_depth`, `sparse`, `fusion` 기록이 같아야 한다.

## 5.2 Reranker (C만)

| Field | 값 | 출처 |
|---|---|---|
| `reranker_id` | `bge-reranker-v2-m3` | 이 문서 |
| `provider` | `local` | 이 문서 |
| `model` | `BAAI/bge-reranker-v2-m3` | adapter `MODEL_ID` |
| `revision` | `953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e` (full commit SHA) | adapter `MODEL_REVISION` |
| `implementation` | `dask.infrastructure.reranking.transformers_bge:TransformersBgeReranker` | production adapter |
| `version` | `git-blob:<sha1>` of `src/dask/infrastructure/reranking/transformers_bge.py` | 기록만 한다. 값은 source revision을 따른다 |
| `config.dtype` | `float16` | adapter `DTYPE` |
| `config.device` | `cuda` | adapter `DEVICE`. CPU fallback 없음 |
| `config.max_pair_tokens` | 2048 (hard budget) | adapter `MAX_LENGTH` |
| `config.truncation` | `false` | adapter. 초과는 truncation이 아니라 실패 |
| `config.trust_remote_code` | `false` | adapter |
| `config.local_files_only` | `true` | runner. 실행은 offline cache에서만 |
| `config.score_semantics` | `raw-logit-higher-is-better` | adapter. sigmoid·정규화 없음 |
| `config.input_semantics` | `query-and-representative-passage-pair` | adapter. title·date·document id·instruction 없음 |

`trust_remote_code`, `truncation`, `score_semantics`, `input_semantics`는 adapter가 **선언**하는 값이며 M4-6 adapter 테스트가 덮는다. 실행 중에 관찰 가능한 값은 revision(snapshot 경로), 모든 parameter의 dtype, device, class, 아키텍처다. 이들은 load 시 adapter가 검사한다.

**Owner 구분.** Run Manifest Spec v0.3은 reranker record의 **구조**(필수 field, revision은 full SHA 형태, moving alias 금지, dtype/device 어휘, finite 수치, method별 null 규칙)만 검사한다. **어떤 model / revision / dtype이 기대값인지는 이 표**이며 `phase2_final_integrity.verify_run`과 `phase2_final_validate`가 검사한다. device 종류는 `reranker.config.device`에, 물리 장치 식별은 `environment.hardware.accelerator`에 한 번씩만 기록한다(accelerator 이름을 reranker config에 쓰지 않는다).

## 5.3 Rerank semantics (C)

- 후보 = fused `candidate_depth` documents. 문서당 대표 passage 1개는 §22.1 규칙(가장 좋은 rank를 준 leg의 passage, 동률 → 최소 `chunk_id`)을 따른다.
- 입력 = `[query, 대표 passage]`만. 한 retrieval 호출당 padded batch 1개.
- 순서 = reranker raw score 내림차순, **정확한 동률은 fused 순서 유지**(`RetrievalService`가 소유). 최종 `retrieval_score`는 reranker score다. RRF score와 합산하거나 정규화하지 않는다.
- 결과 artifact는 후보별 `fused_rank`, `fused_score`, `rerank_score`, `rerank_rank`, 대표 passage SHA-256을 기록하고(`computation.reranking`), `verify_run`이 최종 ranking이 정확히 이 점수들의 정렬 결과인지 다시 계산한다.
- **trace의 출처.** 점수와 passage를 runner가 다시 계산하지 않는다. production service는 재정렬한 후보를 반환하지 않으므로(production code는 바꾸지 않는다), runner는 실제 실행을 관찰한다: (1) 주입한 pass-through 관찰자가 production adapter가 **받은** passage 목록(fused 순서)과 **돌려준** raw score를 기록하고, (2) `retrieve(top_k=candidate_depth)`의 production 결과가 후보별 대표 passage 원문과 reranker score를 주며, (3) production fusion policy가 production leg 위에서 fused 문서 순서와 RRF 점수를 준다. 세 관찰이 후보마다 일치하지 않으면(관찰자가 받은 passage = 결과의 passage, 관찰자가 돌려준 score = 결과의 score) 실행을 중단한다. K_max ranking과 traced 결과도 정확히 같아야 한다(새 tolerance 없음).

## 5.4 Protocol 변경 금지 목록

이 series에서 다음을 바꾸는 것은 별도 tuning experiment이며, 이 series에 섞지 않는다.

Golden, Corpus, parser, chunking, embedding, BM25 tokenizer, BM25 `k1`/`b`, RRF `k`, `candidate_depth`, reranker model, reranker revision, reranker `max_pair_tokens`, dtype, query rewrite, HyDE, multi-query, query expansion, title / date / document id / metadata / document version의 reranker 입력 추가, score normalization, RRF와 reranker score의 가중 결합.

---

# 6. Ranking Unit, K and candidate_depth

- 세 method 모두 **document ranking**을 산출한다(§22.1). metric은 document ranking만 소비한다.
- A의 document score는 chunk cosine의 document max, B는 두 leg document ranking의 RRF fused score, C는 reranker score다. 정렬은 score desc → (동률) 이전 stage 순서다. 이것은 metric 정의의 변경이 아니라 비교 대상(method)의 차이다.
- 각 item의 ranking은 `RetrievalService.retrieve(QueryContext, top_k=K_max)`의 evidence document 순서다. `top_K`는 이 ranking의 prefix이며, runner는 측정 pass에서 `top_k ∈ K`로 받은 결과가 이 prefix와 같은지 검사한다.
- **K는 final ranking에만 적용한다.** C의 순서는 `candidate_depth` 후보 → rerank → final ranking → K이다. `candidate_depth`는 K와 다르다.
- MRR은 K_max = 7 ranking 위에서 계산한다.

## 6.1 Pilot corpus limitation

pilot-v0.1은 7 documents이고 dense leg는 corpus 전체를 반환한다. 따라서 B의 fused 후보는 항상 7개 전체이고, C의 reranker는 항상 7개 전체를 재정렬한다. **이 benchmark는 reranker가 후보를 잘라내는 효과(recall 상한)를 관찰하지 못한다.** C의 효과는 순서 변경만이다. 또한 이 benchmark는 `candidate_depth = 20`, RRF `k = 60`, `max_pair_tokens = 2048`이 production 규모에서 최적이라는 근거가 아니다.

## 6.2 Pairwise comparison

비교는 세 pair로 기록한다. 하나의 3-way 값으로 압축하지 않는다.

| Pair key | earlier → later |
|---|---|
| `dense_to_hybrid` | A → B |
| `dense_to_hybrid_rerank` | A → C |
| `hybrid_to_hybrid_rerank` | B → C |

## 6.3 Known structural limitation (측정하되 고치지 않는다)

M4-5 §12가 관찰했다: `gd-003`과 `gd-004`에서 서로 다른 학사일정 개정판의 대표 passage가 byte 단위로 같다. reranker 입력은 `query + passage`뿐이므로 두 문서를 구별할 정보가 없다. 이 benchmark는 이를 고치지 않는다(title / date / document id 추가 금지, §5.4).

comparison은 이 한계를 **대표 passage SHA-256만으로** 기계적으로 기록한다(`structural_limitations`): 같은 hash를 가진 document 그룹, 그 그룹에 sufficient evidence document와 non-evidence document가 함께 있는지, 그런 item 목록. 어떤 item에도 결과를 보고 label을 붙이지 않는다. 해당 item의 순위 차이는 model 품질 신호로 해석하지 않는다.

---

# 7. Metrics

## 7.1 Quality

Plan §3의 metric role을 그대로 따른다.

| 역할 | Metric |
|---|---|
| Primary (product-fit) | `Sufficiency@1/3/5` |
| Secondary (discriminator) | `Document Recall@1/3/5` (macro, micro), `MRR` |
| Diagnostic | `Quote Hit@K` (frozen P0 parsed text 기준), slice, leg observation, rerank trace |

새 weighted score나 합성 점수를 만들지 않는다. 판정에 쓰는 secondary는 `MRR`과 `Document Recall@K` (macro)이다(M4-4 §10.1과 같다).

## 7.2 Per-query analysis

각 evaluable item에 대해 comparison이 기록한다.

- 세 method의 ranking과 최종 score, B의 dense / sparse leg ranking, C의 rerank trace(fused 순위 → rerank 순위, raw score)
- `S(item)`, evidence group 구조, partial evidence, hard negatives
- first relevant rank와 first sufficient rank (세 method, 진단 관찰값)
- item별 vector `v(item) = (Sufficiency@1, @3, @5, recall_hits@1, @3, @5, reciprocal_rank)`를 method별로, 그리고 §6.2의 세 pair 각각에 대해 `WIN / TIE / LOSS / MIXED` (Pareto dominance, 가중치·합산 없음, 어떤 성분이 바뀌었는지 함께 기록)
- 각 pair에서 later method가 `Sufficiency@K`를 낮춘 item(`sufficiency_regressed`)

3-way WIN/TIE/LOSS는 만들지 않는다.

## 7.3 Diagnostic

M4-4 §9와 같다: Golden metadata slice(`question_type`, `HAS_HARD_NEGATIVE`, `TEMPORAL_CONFLICT_PRESENT`, `HAS_PARTIAL_EVIDENCE`, `MULTI_DOCUMENT_GROUP`, `MULTI_GROUP`, `evidence_form:*`)는 Golden field에서만 파생하며 12 item 규모에서 한 자릿수 표본이다. slice는 판정의 독립 근거가 아니다. hard negative와 same-topic non-evidence document(`supersedes`로 대체된 문서 표시 포함)의 세 method별 rank를 보고한다. aggregate가 좋아져도 distractor 상승은 그대로 보고한다.

---

# 8. Latency

## 8.1 Protocol (M4-4 §7.2 그대로)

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

## 8.2 Measurement boundary

각 boundary는 **별도 호출**로 측정한다. 대표 boundary를 쪼개지 않는다.

| Boundary | A (DENSE) | B (HYBRID) | C (HYBRID_RERANK) |
|---|---|---|---|
| `query_embedding` | `embed_query(text)` | 같음 | 같음 |
| `dense_search@k` | `InMemoryExactSearchIndex.search(vector, top_k=k)` | — | — |
| `legs_read` | — | `PublicationHybridReader.read(vector, text, top_k=candidate_depth)` | 같음 |
| `sparse_leg` | — | `InMemoryBm25Index.search_generation(current, text, top_k=candidate_depth)` | 같음 |
| `fusion` | — | `ReciprocalRankFusionPolicy.fuse(legs, limit=candidate_depth)` | 같음 |
| `rerank` | — | — | `RerankerPort.score(query, 대표 passages)`. passage 목록은 timer 밖에서 준비하고 CUDA sync로 감싼다 |
| **`retrieval@k`** (대표) | `RetrievalService.retrieve(QueryContext, top_k=k)` | 같음 | 같음 |

**C의 `retrieval@k`는 Dense leg(embedding 포함), BM25 leg, RRF, BGE reranker 전체 경로를 포함한다.** reranker는 `top_k`와 무관하게 `candidate_depth` 후보 전체를 채점하므로 `rerank` 시간은 k에 의존하지 않는다.

pass 순서: query마다 `query_embedding` → method별 component boundary → `retrieval@k` (k = 1, 3, 5).

## 8.3 Model load와 warm-up

- **model load는 per-query latency에 포함하지 않는다.** embedding load(`model_load`)와 reranker load(`reranker_load`, C만)는 단일 관찰값으로 `cold_ns`에 기록하며, 판정에 쓰지 않고 품질·latency 판정과 섞지 않는다(M4-4 §7.2와 같은 warm semantics).
- process 안의 phase 순서(frozen): A·B는 model load → corpus load + indexing → first retrieval after ready(cold, 단일 관찰) → quality pass → warm-up 3 pass → measured 20 pass → environment metadata 수집. C는 같은 순서의 맨 앞에 `reranker_load`를 둔다(production wiring이 reranker를 embedding보다 먼저 load한다). `verify_run`이 `phase_order`를 이 값과 대조한다.
- BGE는 first retrieval(cold)과 quality pass의 reranker 호출, 그리고 warm-up 3 pass 동안 이미 호출된 뒤에 measured pass에 들어간다. measured pass와 warm-up pass의 query·pass 구조는 세 method가 같다.
- 한 번도 호출되지 않은 상태로 첫 measured 호출을 하는 일이 없으므로(CUDA context, kernel 선택, allocator 초기화는 cold 단계에서 끝난다) model residency의 초기 비용은 measured 값에 들어가지 않는다.

## 8.4 판정 통계량과 공정성

- 대표 latency는 `retrieval@k`의 p50, p95, mean, max이다. method의 latency 수용 판정은 K = 1/3/5 중 **최대 p95**를 쓴다(ADR-001 §4.5 적용 방식, M4-4 §7.2와 같다).
- 세 method의 latency 비교는 **차이를 ms와 상대 %로 기록**한다. 이 benchmark는 상대 증가율의 상한을 만들지 않는다(§9.1은 절대 target만 쓴다).
- GPU thermal / clock 상태는 통제하지 않고 기록한다(driver·clock·power는 reference profile이 고정하지 않는다). 고정 실행 순서(§10)에서 나중 method일수록 더 예열된 GPU에서 측정되므로 **편향 방향은 가장 무거운 C에 불리한 쪽**이다. 결과를 본 뒤 순서를 바꾸지 않는다.
- component-level phase timing(§8.2의 `query_embedding`, `legs_read`, `sparse_leg`, `fusion`, `rerank` 등)은 diagnostic이며, GPU async execution과 host/device overlap 때문에 각 component timing의 합이 end-to-end retrieval timing과 정확히 같을 필요는 없다. 실제 latency 판정은 `retrieval@k` p95만 쓰고, component timing의 합계로 quality나 latency 판정을 만들지 않는다.
- 같은 hardware·runtime 조건이 깨진 run은 `latency_comparable = false`이며 canonical comparison은 만들어지지 않는다(§12).

---

# 9. Pre-registered Decision Rule

판정은 aggregate와 per-query 결과에서 기계적으로 산출한다. **새 threshold, 허용 오차, 가중치를 만들지 않았다.** 사용하는 수치 기준은 ADR-001 §4.5의 100 ms 하나뿐이다. 구현은 `scripts/phase2_final_comparison.py:decide`이며 `tests/test_phase2_final.py`의 `DecisionRuleTest`가 아래 표의 각 행을 덮는다.

## 9.1 Pairwise verdict (M4-4 §10.3을 세 pair에 적용)

pair (simple, complex) = §6.2의 (earlier, later)에 대해, M4-4 §10.1·§10.2의 정의를 그대로 쓴다.

- **Primary.** 모든 K ∈ {1, 3, 5}에서 `Sufficiency@K`를 비교한다. `PRIMARY_IMPROVED` (모든 K에서 complex ≥ simple, 적어도 한 K에서 >), `PRIMARY_REGRESSED`, `PRIMARY_MIXED`, `PRIMARY_TIE`.
- **Secondary** (`PRIMARY_TIE`일 때만 판정에 사용): `MRR`, `Document Recall@K` (macro, 모든 K)를 같은 dominance 방식으로 `SECONDARY_IMPROVED / REGRESSED / MIXED / TIE`.
- **Latency.** `LATENCY_ACCEPTABLE(M)` ⇔ latency가 comparable이고 M의 warm `retrieval@k` p95 최대값(K = 1/3/5) ≤ 100 ms (ADR-001 §4.5 owner target). **세 method(DENSE, HYBRID, HYBRID_RERANK) 모두에 같은 통계량과 같은 target을 적용한다**(owner 확정). HYBRID_RERANK의 latency는 Dense leg, BM25, RRF, BGE reranker를 포함한 warm retrieval 전체 경로이며 model load는 제외한다. 상대 latency threshold는 없다.
- **Item veto.** complex가 simple보다 `Sufficiency@K`가 낮은 item이 하나라도 있으면(어느 K에서든) 그 pair에서 complex를 지지하지 않는다.

| 조건 | Verdict | 승자 |
|---|---|---|
| `PRIMARY_IMPROVED`, item veto 없음, `LATENCY_ACCEPTABLE(complex)` | `COMPLEX_SUPPORTED` | complex |
| `PRIMARY_IMPROVED`이지만 item veto가 있거나 latency 미수용 | `INCONCLUSIVE` | 없음 |
| `PRIMARY_MIXED` | `INCONCLUSIVE` | 없음 |
| `PRIMARY_TIE` + `SECONDARY_IMPROVED` | `INCONCLUSIVE` (discriminator만의 개선은 product success가 아니다, Plan §3) | 없음 |
| `PRIMARY_TIE` + `SECONDARY_TIE / MIXED / REGRESSED` | `SIMPLE_PREFERRED` (품질 이점 없이 단계만 추가) | simple |
| `PRIMARY_REGRESSED` | `SIMPLE_PREFERRED` | simple |

## 9.2 세 method의 결론

한 method는 **다른 두 method를 모두 이길 때에만** `best`이다(pair에서 승자로 기록된 method). owner 확정: 이 규칙은 작은 pilot Golden에서 억지로 winner를 만들지 않기 위한 보수적 canonical comparison rule이며, 새 aggregate score나 threshold를 만들지 않는다. 아래에서 A = DENSE, B = HYBRID, C = HYBRID_RERANK이고 `X > Y`는 pair에서 X가 승자, `X = Y`는 승자 없음(tie 또는 `INCONCLUSIVE`)이다.

| 예 | `decision` |
|---|---|
| C > A, C > B | `HYBRID_RERANK_BEST_MEASURED` |
| A > B, B > C, C > A (순환) | `INCONCLUSIVE` |
| C > A, C = B | `INCONCLUSIVE` |
| A > B, A = C | `INCONCLUSIVE` |

| 결과 | `decision` |
|---|---|
| A가 B와 C를 모두 이김 | `DENSE_BEST_MEASURED` |
| B가 A와 C를 모두 이김 | `HYBRID_BEST_MEASURED` |
| C가 A와 B를 모두 이김 | `HYBRID_RERANK_BEST_MEASURED` |
| 그 외 (어느 method도 둘 다 이기지 못함) | `INCONCLUSIVE` |

한 pair에는 승자가 최대 하나이므로 두 method가 동시에 `best`일 수 없다. 어느 한 pair라도 승자가 없으면 그 pair의 두 method는 상대를 이긴 것이 아니므로 어느 쪽도 `best`가 될 수 없고, 순환도 같은 이유로 `INCONCLUSIVE`가 된다. 구현은 `scripts/phase2_final_comparison.py:synthesize`이며 위 예를 테스트한다.

## 9.3 이 규칙이 하지 않는 것

- latency 이득·손실을 품질과 교환하는 상대 기준을 만들지 않는다. latency 증가는 ms와 %로 기록하고 §9.1의 절대 target만 판정에 들어간다. 품질 개선 대비 latency 증가의 가치 판단은 M4-8의 입력이다.
- 어느 method도 production default로 채택하지 않는다(§1.3).
- `DENSE_BEST_MEASURED`는 "Dense가 좋다"가 아니라 "이 protocol에서 더 복잡한 pipeline이 품질 이점을 보이지 못했다"이다.

## 9.4 Pre-run disclosure

- M4-4에서 Dense의 `Sufficiency@3 = @5 = 1.0`, `Sufficiency@1 = 10/12`이다. `gd-002`의 유일한 evidence group은 두 문서를 요구하므로 어떤 method도 `Sufficiency@1`을 만족할 수 없다. 이 pilot에서 `Sufficiency@1`이 오를 수 있는 여지는 최대 한 item(`gd-004`)이다. 이 ceiling은 결과 해석에 반드시 함께 보고한다.
- M4-5 §12: `gd-003`, `gd-004`는 §6.3의 한계를 가진다.
- M4-4 Hybrid의 warm `retrieval@k` p95는 약 18.7 ms이고 M4-5 smoke의 BGE 추가분은 약 20 ms 수준이었다. 100 ms target에 대한 여유가 크다고 예상되지만, 이는 예상이며 판정은 측정값으로만 한다.

## 9.5 Statistical honesty

- 1 item = 1/12 ≈ 8.33 percentage point다. 결과 문장은 "현재 Golden v1 / pilot-v0.1에서 X → Y"로만 쓴다.
- 통계적 유의성 검정을 하지 않으며 "통계적으로 유의하다"고 쓰지 않는다. pilot corpus와 Golden 범위 밖으로 일반화하지 않는다.
- metric 차이는 **percentage point(pp)**(비율의 절대 차 × 100, MRR은 절대 차), latency 차이는 ms와 상대 %로 표기하며 둘을 섞지 않는다.

---

# 10. Execution Order

순서는 실행 전에 고정하며, **결과를 본 뒤 바꾸지 않는다.**

```
1. DENSE          (fresh process, position 1)
2. HYBRID         (fresh process, position 2, --after DENSE result)
3. HYBRID_RERANK  (fresh process, position 3, --after HYBRID result)
4. comparison     (3 results → 1 comparison)
5. manifests      (3 results → 3 Run Manifest v0.3)
6. collection validation   (scripts.run_manifest over evaluation/manifests)
7. final triple validation (scripts.phase2_final_validate)
```

근거: (1) 포함 관계(A ⊂ B ⊂ C)의 순서이며 M4-4의 A → B 전례(§7.2)의 연장이다. (2) 각 run은 직전 run의 path·SHA-256·digest를 `execution.predecessor`에 기록하고, comparison이 그 기록이 실제 파일과 같은지로 순서를 확인한다(파일 시각은 쓰지 않는다). (3) 순서를 교차·반복(예: ABCCBA)하면 같은 구성의 canonical run이 둘 이상이 되어 §13의 "하나를 골라 쓰지 않는다" 원칙과 충돌한다. 고정 순서의 편향 방향은 §8.4에 기록했다. 더 나은 고정 순서를 찾지 못했다.

사전 조건(canonical run 시작 전에 확인): clean working tree에서 FROZEN protocol과 merge된 tooling을 가진 새 `main` SHA, offline cache에 pinned BGE snapshot, 다른 GPU compute process 없음, `HF_HUB_OFFLINE=1`.

---

# 11. Runs, Artifacts and Provenance

## 11.1 Canonical vs diagnostic

| 구분 | 조건 | 출력 |
|---|---|---|
| Canonical | §11.2의 모든 조건, §4/§5 모든 검사 통과, 세 run이 같은 revision·machine·lock | `evaluation/results/`의 result artifact + `evaluation/manifests/`의 Run Manifest |
| Diagnostic | 그 외 (dirty tree, smoke, bug 확인) | `evaluation/results/` **밖**에만 쓴다. `run_class = DIAGNOSTIC`. Run Manifest를 만들지 않는다 |

canonical run은 dirty working tree에서 실행하지 않는다. protocol branch의 dirty tree에서 canonical benchmark를 실행하지 않는다. diagnostic 결과를 canonical로 옮기거나 이름을 바꾸어 재사용하지 않는다.

## 11.2 Source snapshot, reference environment, GPU

M4-4 §11.1.1~§11.1.3을 그대로 적용한다: 시작과 발행 직전의 source snapshot(HEAD, tracked / staged diff, untracked path와 bytes SHA-256)이 clean이고 같아야 하며, 빠지는 것은 `evaluation/results/p2-*.json`과 `evaluation/manifests/run-p2-*.yaml` 형태의 untracked output뿐이다. reference environment(device `cuda` exact, GPU 목록 exact, host RAM class)는 ADR-001 §4.4가 등재한 Phase 1 latency artifact에서 읽는다. 세 run 사이 exact 항목이 하나라도 다르거나 어느 run이든 guard를 통과하지 못했으면 canonical comparison을 만들지 않는다. 다른 GPU compute process는 model load 전과 측정 후에 nvidia-smi로 조회하고, 자기 process 외의 process가 있거나 조회할 수 없으면 실패한다.

## 11.3 Identity

```
benchmark_series_id   phase2-final-series-001
stage                 P2_FINAL_RETRIEVAL_COMPARISON
run_id                p2-final-{dense|hybrid|hybrid-rerank}-kanana-c0-{rev8}
result                evaluation/results/{run_id}.json
comparison            evaluation/results/p2-final-comparison-{rev8}.json
manifest              evaluation/manifests/run-{run_id}.yaml
failed series         evaluation/failed-runs-p2-final/{rev8}/
```

`{rev8}`은 실행 source revision의 앞 8자리다. 이름이 `p2-` 로 시작하므로 M4-4와 같은 allowed-output 규칙이 적용된다.

## 11.4 Artifact contract

- **Result artifact** (`phase2-final-method-run-v1`, kind `PHASE2_FINAL_METHOD_RUN`): M4-4 `phase2-method-run-v1`의 구조를 재사용하고 최소로 확장한다. run identity(`run_id`, `method`, `run_class`, `stage`), `computation`(protocol / input / series identity, controls, candidate, **retrieval record(v0.3, `reranker` 포함)**, code constants, components, chunk check, evaluable partition, queries, per-item rankings, legs, **`reranking` trace(C만)**, Phase 1 fidelity, K-boundary ties, metrics), `execution`(series, method order, position, predecessor), `environment_guard`, `latency`(raw samples와 요약, cold 단일 관찰), `environment`, `provenance`(source snapshot, 발행 직전 재검증).
- **Seals.** `computation_sha256`, `payload_sha256`. canonical bytes(key 정렬, `ensure_ascii=false`, 2-space indent, LF, 끝의 단일 LF, non-finite 금지)와 다르면 digest가 맞아도 거부한다. 기존 파일을 덮어쓰지 않는다. 파일 SHA-256은 최종 bytes에서 계산한다.
- **`verify_run`** (`scripts/phase2_final_integrity.py`)은 seal에 더해 method별 null 규칙, canonical run의 모든 frozen value(§4, §5, 위 `FROZEN_*`), clean source provenance, environment guard, `phase_order`, **latency 요약이 raw sample에서 다시 계산되는지**, C의 rerank trace가 최종 ranking을 정확히 만드는지를 검사한다.
- **Comparison artifact** (`phase2-final-comparison-v1`, kind `PHASE2_FINAL_RETRIEVAL_COMPARISON`, `comparison_sha256`): 세 입력의 path·파일 SHA-256·run_id·method·digest, 공통 identity(source revision, protocol, Golden, corpus, series, candidate config, controls, 세 retrieval record digest, hybrid stage digest, reranker digest, K), fairness 검사 결과, aggregate(method별 metric, pairwise delta), latency(method별 요약, pairwise 차이, 수용 여부, cold 진단), per-query(§7.2), slice, distractor 분석, structural limitation, §9의 decision. `--verify`는 seal을 확인한 뒤 기록된 입력 파일에서 comparison 전체를 다시 계산해 정확히 같아야 한다.
- **Run Manifest v0.3** (`run-manifest-v0.3`): 기록 형식은 `run-manifest-spec.md` §4.5.2 / §5.5 / §10.3이 소유한다. `benchmark_plan_*`는 이 문서의 version / path / hash를 가리킨다. manifest는 result에서 생성하며 값을 다시 유도하거나 입력하지 않는다.
- **Validators.** `scripts/run_manifest.py` (RM1–RM12, 세 schema version), `scripts/phase2_final_validate.py` (§12). 기존 `scripts/phase2_validate.py`는 M4-4 pair만 검증하며 의미를 바꾸지 않았다.

M4-7 comparison은 M4-4의 semantic helper(`first_rank`, `dominance`, `slices_of`, `compare_values`)를 `scripts/phase2_comparison.py`에서 import한다. 그 파일의 SHA-256이 comparison artifact에 기록되므로, helper 정의가 바뀌면 기존 comparison은 재계산에서 거부된다.

## 11.5 Runner

`scripts/phase2_final_runner.py`가 final method result를 만드는 유일한 execution owner다. 한 invocation은 정확히 한 method를 한 process에서 실행하며 세 method를 이어서 실행하는 mode는 없다. runner는 retrieval, fusion, rerank를 구현하지 않는다. production composition이 조립한 객체를 호출하고 측정·기록한다.

- **CLI.** `--method {DENSE,HYBRID,HYBRID_RERANK}`, `--device`, `--cache-dir`(embedding과 reranker snapshot의 offline cache), `--after`(직전 method의 canonical result), 그리고 `--canonical` 또는 `--diagnostic-output PATH` 중 하나. canonical 결과의 경로는 호출자가 고르지 않고 §11.3의 이름으로 정해진다. gate를 건너뛰는 option(`--force`, `--allow-draft` 등)은 없다.
- **Gate (모두 fail-closed).** protocol 파일을 **실행 시점에** 읽어 `Status`가 `FROZEN`인지 확인하고, version과 SHA-256을 그 bytes에서 계산한다(hash를 코드에 두지 않는다). canonical은 clean working tree, tracked 입력(protocol, Golden, corpus manifest와 scope, Phase 1 plan과 reference, `uv.lock`)의 commit 상태, 의도적으로 git-ignore된 파생 입력(C0 payload, P0 text, raw source)의 SHA-256 일치, 격리된 reference environment와 GPU, 코드 상수·embedding candidate·reranker가 §5와 같음, quarantine되지 않은 revision을 요구한다.
- **Diagnostic.** `--diagnostic-output`의 결과는 `run_class = DIAGNOSTIC`이며 `evaluation/results/` 밖에만 쓰고 manifest를 갖지 못한다. canonical admission의 어느 지점도 통과하지 못한다.
- **Predecessor.** `--after`의 파일은 final verifier로 읽으므로 M4-4 artifact는 predecessor가 될 수 없다. 이름을 믿지 않고 method, run class, series, source snapshot, seal, guard, canonical 경로를 확인하며, protocol과 frozen 입력의 동일성을 확인한다. 실행 후에는 `compare`가 검사할 공유 field(`protocol`, `inputs`, `candidate`, `controls`, `code_constants`, `chunks`, `evaluation`, `queries`)와 environment를 predecessor와 대조하고, 다르면 쓰지 않는다.
- **Quality / trace / latency.** §6, §5.3, §8을 그대로 실행한다. warm-up pass의 결과는 어느 기록에도 들어가지 않는다. 측정된 모든 호출은 K_max ranking의 prefix와 (document, chunk)가 같아야 한다.
- **Publication.** snapshot을 다시 확인하고, seal하고, `verify_run`이 최종 bytes를 통과시킨 뒤에만 atomic no-overwrite 쓰기로 발행한다. 어느 단계에서든 실패하면 canonical 경로에 아무것도 남지 않는다. 기록된 ranking만으로 기록된 metric이 다시 계산되는지도 발행 전에 확인한다.
- **Quarantine와 tombstone.** runner는 tombstone을 만들지 않는다. tombstone은 §13의 commit된 기록이며 소유자는 `phase2_final_integrity`다. runner는 quarantine된 revision을 거부할 뿐이다.

---

# 12. Canonical Admission

다음 중 **하나라도** 불일치하면 canonical comparison / manifest / 승인을 만들지 않는다. fail-open은 없다.

1. protocol 문서의 `Status`가 `FROZEN`이 아님
2. source가 dirty이거나 시작·발행 직전 snapshot이 다름, 세 run의 source revision / snapshot이 다름, comparison 생성 시점의 HEAD가 run의 revision과 다름
3. protocol SHA-256, Golden, corpus, C0 payload, Phase 1 reference / plan의 hash 또는 version이 §4와 다름
4. controls, embedding candidate, K, K_max, 평가 partition, query text가 세 run 사이에서 다름
5. BM25 / RRF / `candidate_depth`가 §5.1과 다르거나 B와 C 사이에서 다름
6. reranker가 C에 없거나 A·B에 있음, 또는 §5.2의 어느 값이든 다름 (model, revision, implementation, dtype, device, max pair tokens, truncation, trust_remote_code, semantics)
7. result 파일 SHA-256 또는 seal이 manifest, comparison과 다름, 세 run이 서로 다른 파일이 아님, method가 slot과 다름
8. execution chain(A → B → C, 각 run이 직전 run의 exact bytes를 기록)이 깨짐
9. runtime identity(OS, CPU, Python, dependency lock, package, thread 설정, device, GPU, `pdftotext`)가 세 run 사이에서 다름, 또는 reference-environment / GPU guard 불통과
10. Dense baseline preservation 또는 C의 후보가 B의 fused ranking과 다름(§4)
11. 이 series의 `(source_revision, benchmark_series_id)`가 failed-series tombstone으로 quarantine됨, tombstone이 malformed (§13)

`scripts/phase2_final_validate.py`는 네 산출물(세 manifest + comparison)을 입력으로 위 조건을 모두 검사하고, 추가로 manifest마다 RM1–RM12를, 세 manifest의 collection(RM6: 같은 series, 같은 C0 / embedding / hybrid stage, method당 한 run)을 검사한다.

---

# 13. Failed Runs and Reruns

- **canonical 3-way comparison은 세 run이 모두 valid해야 성립한다.** partial success(예: DENSE·HYBRID 성공, HYBRID_RERANK 실패)는 canonical decision으로 승격하지 않는다. comparison은 세 run 중 하나라도 없으면 만들어지지 않는다.
- **결과가 나쁘다는 이유로 재실행하지 않는다.** 같은 구성의 canonical run이 둘 이상이면 모두 보고하고 하나를 골라 쓰지 않는다. (M4-4 §11.4)
- **gate를 통과하지 못한 series.** run들이 artifact를 만든 뒤 어떤 gate(comparison, manifest, collection, 최종 validator)에서 실패하면, 그 series는 tombstone(`phase2-final-failed-series-v1`)으로 `evaluation/failed-runs-p2-final/{rev8}/`에 byte 그대로 보존한다. tombstone은 `canonical_status = REJECTED`, `canonical_decision = null`, `rerun_required = FULL`만 허용하고 보존 파일의 SHA-256을 기록하며 파일들의 identity에 묶인다(`phase2_final_integrity.load_tombstone`). quarantine key는 `(source_revision, benchmark_series_id)`이다. `phase2-final-series-001`은 이 protocol v1의 논리적 benchmark series identity이며 재실행으로 바뀌지 않는다. series identity와 execution attempt는 다른 개념이다: FULL 재실행은 같은 series의 새 attempt이고, attempt는 `source_revision`, `run_id`, result SHA-256으로 식별한다(새 field를 두지 않는다). 따라서 Run Manifest Spec §7.1의 "다른 series가 기존 ID를 재사용하면 안 됨"과 충돌하지 않는다. quarantine된 attempt의 key만 거부되며, 같은 id의 새 revision은 승인된다. 이 key는 comparison, manifest emitter, 최종 validator 모두에서 승인을 거부하며, 형식이 깨진 tombstone은 모든 승인 지점을 멈춘다. 재실행은 **FULL**이다: 세 method를 새 clean revision에서 DENSE부터 다시 실행한다. 이 규칙은 M4-4 전례(`evaluation/failed-runs/3550cbfa`)와 `phase2_integrity.load_tombstone`이 이미 강제하는 값이다.
- M4-4 quarantine 디렉터리(`evaluation/failed-runs/`)는 M4-4 tombstone만 받는다. 이 series는 별도 디렉터리를 쓴다.
- 실패한 run의 artifact도 보고한다. tombstone이 있는 디렉터리는 다음 canonical run 전에 commit한다(runner의 source snapshot이 allowed output 밖의 untracked 파일을 dirty로 취급한다).
- **FULL ONLY (owner 확정).** canonical triple을 구성하는 어느 단계에서든 canonical admission을 완료하지 못하면 그 revision / series를 canonical로 승격하지 않고, tombstone으로 quarantine하며, **성공한 부분 run을 새 canonical triple에 재사용하지 않는다.** 재실행은 DENSE부터 세 method를 모두 새로 실행하는 FULL이다. PARTIAL 재실행은 M4-7 v1의 범위 밖이다. 이는 artifact를 만들기 전의 infrastructure 실패(OOM, driver 오류, model load 실패 등)에도 똑같이 적용된다: 이전 시도에서 남은 canonical artifact는 어느 것도 새 triple의 입력이 되지 않고, 남은 것이 있으면 tombstone에 보존한 뒤 새 clean revision에서 실행한다(tombstone commit이 HEAD를 바꾼다). 후행 method의 artifact만 없는 시도도 `runs.<METHOD>.result = null`로 같은 tombstone에 기록한다. 시도가 canonical artifact를 하나도 남기지 않았다면 보존할 것도 재사용될 것도 없으며, 다음 시도는 어차피 DENSE부터다.

---

# 14. Change Control and Freeze Procedure

- §4/§5의 값, §6, §8 latency protocol, §9 판정 규칙, §10 실행 순서, §12 admission을 바꾸면 새 protocol version과 새 series다.
- RRF `k`, `candidate_depth`, BM25 `k1`/`b`, tokenizer, reranker model / revision / `max_pair_tokens`를 다른 값으로 돌리는 것은 **별도 tuning experiment**다. 이 series에 섞지 않으며, 이 series의 결과를 본 뒤 설정을 바꿔 재실행한 결과로 이 series를 대체하지 않는다.
- Golden Dataset, corpus, Phase 1 artifact, Phase 1 Benchmark Plan, M4-4 canonical artifact와 M4-4 protocol은 이 benchmark에 맞추어 수정하지 않는다.
- **Freeze procedure.** (1) 이 문서, `run-manifest-spec.md` v0.3, `scripts/phase2_final_*`, `scripts/run_manifest.py`, 테스트가 review를 통과한다. (2) M4-7 runner(`scripts/phase2_final_runner.py`)가 review를 통과하고, `--diagnostic-output`으로 세 method의 실제 production 경로(실제 모델·corpus·GPU)가 동작함을 operability만 확인한다(diagnostic 결과는 어떤 판단에도 쓰지 않으며 `evaluation/results/`에 두지 않는다). (3) 위가 `main`에 merge된 뒤, `Status`를 `FROZEN`으로 바꾸는 commit을 한다. 이 변경은 문서 bytes를 바꾸므로 canonical run이 기록하는 protocol SHA-256은 `FROZEN` bytes의 hash다. (4) 첫 canonical run 이후에는 이 문서의 어떤 byte를 바꾸더라도 새 version과 새 `benchmark_series_id`가 필요하며, 기존 run과 직접 비교하지 않는다.

---

# 15. Non-Goals

```
reranker 선정 / 재선정 / reranker tuning
Query rewrite, HyDE, multi-query, query expansion
Vector DB 도입
tokenizer / BM25 k1·b / RRF k / candidate_depth tuning
Golden Dataset / corpus 변경
Phase 1 Dense baseline (P0 / C0 / Kanana / S0) 변경
gd-003 / gd-004 구조적 한계의 해소 (title / date / document id / metadata 추가)
production code, adapter, query limit의 변경
production default 채택, ADR, retrieval_mode 변경  (M4-8)
generation / local LLM
```

---

# 16. Execution (planned; not run)

`Status`가 `FROZEN`이고 runner가 merge된 뒤, 새 clean `main` revision에서만 실행한다.

```
# A, B, C: clean revision, application runtime, one process each, in this order
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_final_runner \
    --method DENSE --device cuda --canonical
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_final_runner \
    --method HYBRID --device cuda --canonical \
    --after evaluation/results/p2-final-dense-kanana-c0-{rev8}.json
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python -m scripts.phase2_final_runner \
    --method HYBRID_RERANK --device cuda --canonical \
    --after evaluation/results/p2-final-hybrid-kanana-c0-{rev8}.json

# comparison (stdlib only)
.venv/bin/python -m scripts.phase2_final_comparison \
    --dense evaluation/results/p2-final-dense-kanana-c0-{rev8}.json \
    --hybrid evaluation/results/p2-final-hybrid-kanana-c0-{rev8}.json \
    --hybrid-rerank evaluation/results/p2-final-hybrid-rerank-kanana-c0-{rev8}.json \
    --output evaluation/results/p2-final-comparison-{rev8}.json

# Run Manifests v0.3 (evaluation runtime: YAML + JSON Schema)
.venv-stage1/bin/python -m scripts.phase2_final_manifest evaluation/results/p2-final-dense-kanana-c0-{rev8}.json
.venv-stage1/bin/python -m scripts.phase2_final_manifest evaluation/results/p2-final-hybrid-kanana-c0-{rev8}.json
.venv-stage1/bin/python -m scripts.phase2_final_manifest evaluation/results/p2-final-hybrid-rerank-kanana-c0-{rev8}.json
.venv-stage1/bin/python -m scripts.run_manifest evaluation/manifests

# final triple gate
.venv-stage1/bin/python -m scripts.phase2_final_validate \
    evaluation/manifests/run-p2-final-dense-kanana-c0-{rev8}.yaml \
    evaluation/manifests/run-p2-final-hybrid-kanana-c0-{rev8}.yaml \
    evaluation/manifests/run-p2-final-hybrid-rerank-kanana-c0-{rev8}.yaml \
    evaluation/results/p2-final-comparison-{rev8}.json
```

diagnostic run은 `--canonical` 대신 `--diagnostic-output <evaluation/results 밖의 경로>`를 쓴다.

---

# 17. Remaining Open Decisions

없음. §9.1(100 ms), §9.2(3-way 합성), §13(FULL ONLY와 series identity)은 owner가 확정했다. `Status`를 `FROZEN`으로 바꾸는 것은 §14의 절차를 따르는 별도 commit이며, 그 commit은 `Status` 줄만 바꾼다.
