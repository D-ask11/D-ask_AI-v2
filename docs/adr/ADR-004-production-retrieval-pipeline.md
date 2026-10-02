# ADR-004 — Production Retrieval Pipeline 결정

# 1. Status

```
Accepted (2026-10-02)
```

- 작성일: 2026-10-02
- 소유: M4-8 (최종 retrieval pipeline 결정). 소유 경계는 `docs/evaluation/phase2-final-retrieval-benchmark-protocol.md` §1.3이다.
- 입력: M4-7 canonical comparison (§4). 이 ADR은 M4-7의 측정값을 **재측정하지도, 수정하지도 않는다**.
- 범위: **현재 pilot corpus(`pilot-v0.1`), 현재 Golden Dataset(`golden-v1`), 현재 frozen benchmark protocol(v1)** 조건. 이 범위 밖으로 일반화하지 않는다(§7).

---

# 2. Context

Phase 2 Advanced Retrieval은 Phase 1의 frozen Dense baseline을 통제군으로 두고, 더 복잡한 pipeline이 측정 가능한 이득을 만드는지를 비교했다.

```
DENSE          : Phase 1 baseline (Kanana embedding + C0 + S0)
HYBRID         : DENSE + BM25 → RRF fusion
HYBRID_RERANK  : HYBRID + BGE reranker
```

M4-7은 세 method를 하나의 frozen protocol 아래에서 측정하고 그 결과를 기계적 규칙(protocol §9)으로 종합했다. protocol은 의도적으로 **채택 판단을 M4-7에서 분리했다**: M4-7의 결론은 "이 protocol에서 X가 가장 좋게 측정되었다"까지이고, production default 채택·ADR·`Settings.retrieval_mode` 기본값은 M4-8이 소유한다(protocol §1.3, §9.3).

따라서 이 ADR이 답하는 질문은 하나다.

> 측정 결과를 입력으로, production default retrieval pipeline을 무엇으로 둘 것인가.

---

# 3. Candidates

| 후보 | 구성 | 추가되는 것 |
|---|---|---|
| DENSE | dense retrieval만 | (Phase 1 baseline) |
| HYBRID | dense + BM25 → RRF | sparse index, fusion policy |
| HYBRID_RERANK | HYBRID → BGE reranker | 위 + reranker model (GPU load) |

후보 구성의 고정된 값(BM25 tokenizer / `k1` / `b`, RRF `k`, `candidate_depth`, reranker와 `max_pair_tokens`)은 protocol과 각 Run Manifest가 소유한다. 이 ADR은 그 값을 다시 정하지 않는다.

---

# 4. Evidence

## 4.1 Source of truth

| 항목 | 값 |
|---|---|
| Comparison artifact | `evaluation/results/p2-final-comparison-ff55b9e0.json` |
| 종합 결과 (`decision.decision`) | `DENSE_BEST_MEASURED` |
| Source revision | `ff55b9e0cba29d3b5740a76ec0d9f98cbb92eca8` |
| Protocol | `docs/evaluation/phase2-final-retrieval-benchmark-protocol.md` v1 (FROZEN) |
| Golden / Corpus | `golden-v1` / `pilot-v0.1` |
| Run Manifests | `evaluation/manifests/run-p2-final-{dense,hybrid,hybrid-rerank}-kanana-c0-ff55b9e0.yaml` |
| Validation | `scripts.phase2_final_validate` → `VALID: Phase 2 final canonical triple` |

아래 숫자는 위 comparison artifact에서 옮긴 것이며, 옮긴 값을 artifact와 기계적으로 대조했다. 값이 다르면 artifact가 우선한다.

## 4.2 측정값 (12 evaluable items)

| Metric | DENSE | HYBRID | HYBRID_RERANK |
|---|---|---|---|
| Sufficiency@1 | 0.8333 | 0.7500 | 0.7500 |
| Sufficiency@3 | 1.0000 | 1.0000 | 1.0000 |
| Sufficiency@5 | 1.0000 | 1.0000 | 1.0000 |
| MRR | 0.9444 | 0.9167 | 0.8611 |
| warm retrieval p95, K=1/3/5 중 최대 (ms) | 18.45 | 18.79 | 35.22 |

- 12 evaluable item에서 item 하나는 8.33 percentage point다(artifact `aggregate.item_weight_pp`). 통계적 유의성 검정은 하지 않았고 유의하다고 주장하지 않는다(artifact `decision.statistical_note`).
- 세 method 모두 protocol §9.1의 latency target(warm p95 ≤ 100 ms, ADR-001 §4.5)을 충족한다(`LATENCY_ACCEPTABLE`). latency는 탈락 사유가 아니다.

## 4.3 Pairwise 판정 (protocol §9)

| Pair | 판정 | item 단위 WIN / TIE / LOSS (complex가 simple 대비, Pareto dominance, protocol §7) |
|---|---|---|
| DENSE → HYBRID | `SIMPLE_PREFERRED` | 1 / 9 / 2 |
| DENSE → HYBRID_RERANK | `SIMPLE_PREFERRED` | 0 / 9 / 3 |
| HYBRID → HYBRID_RERANK | `SIMPLE_PREFERRED` | 1 / 8 / 3 |

종합: `DENSE_BEST_MEASURED`. protocol §9.3은 이 결과를 "Dense가 좋다"가 아니라 **"이 protocol에서 더 복잡한 pipeline이 품질 이점을 보이지 못했다"**로 읽도록 못박는다. 이 ADR도 그 해석을 따른다.

---

# 5. Decision

```
Production default retrieval pipeline : DENSE
Settings.retrieval_mode 기본값        : RetrievalMode.DENSE   (코드 변경 없음, §9)
HYBRID / HYBRID_RERANK                : 구현·설정 선택지로 유지. production default로 채택하지 않음
```

이 결정은 **현재 pilot corpus, 현재 Golden Dataset, 현재 frozen protocol에서 DENSE가 가장 좋은 measured result를 보였고, 추가 복잡성(Hybrid / Reranker)이 측정 가능한 이득을 만들지 못했다**는 사실에 근거한 production decision이다. DENSE가 retrieval 방식으로서 일반적으로 우월하다는 판단이 아니다.

이 ADR이 바꾸지 않는 것: `retrieval_top_k`(provisional 서비스 값), `retrieval_candidate_depth`, embedding(ADR-001), chunking(ADR-002), search store(ADR-003).

---

# 6. Rationale

1. **측정된 품질이 가장 높다.** DENSE는 Sufficiency@1(0.8333 vs 0.7500 / 0.7500)과 MRR(0.9444 vs 0.9167 / 0.8611) 모두에서 가장 높다.
2. **Sufficiency@3 / @5는 세 method가 동일하다(1.0000).** 따라서 Hybrid / Reranker가 상위 K 안의 sufficiency를 더 끌어올린 근거는 없다. Sufficiency의 차이는 @1에서만 나타났다(보조 지표인 document recall(macro)@3도 DENSE 1.0000, HYBRID / HYBRID_RERANK 0.9583으로 DENSE가 높거나 같다).
3. **HYBRID는 품질 이득을 만들지 못했다.** DENSE 대비 Sufficiency@1과 MRR이 낮았다. item 단위로는 loss 2건, win 1건이다.
4. **HYBRID_RERANK도 품질 이득을 만들지 못했다.** DENSE 대비 Sufficiency@1과 MRR이 낮고(win 0건, loss 3건), HYBRID 대비로도 MRR이 낮다(win 1건, loss 3건).
5. **Reranker는 latency를 늘렸다.** warm retrieval p95 최대값이 18.79 ms(HYBRID)에서 35.22 ms(HYBRID_RERANK)로 올랐고 DENSE와는 약 2배 차이다. 다만 모두 100 ms target 안이므로 이것은 부차적 사유다. 품질 이득이 있었다면 수용 가능한 비용이었다.
6. **복잡성 대비 이득이 없다.** HYBRID는 sparse index와 fusion policy를, HYBRID_RERANK는 추가로 reranker model(GPU load, cold 진단에서 `reranker_load` 약 1.4 s)을 운영 대상에 더한다. 측정 가능한 이득이 없는 상태에서 이를 default에 두지 않는다. 이 복잡성 판단은 정성적이며, protocol §9.3이 M4-8의 입력으로 남긴 가치 판단이다. 새 threshold나 가중치를 만들지 않았다.

## 6.1 Latency Trade-off

latency는 이 결정의 주된 사유가 아니라 **부차적 비용 정보**다. 세 method 모두 warm retrieval p95 ≤ 100 ms target(ADR-001 §4.5, protocol §9.1)을 충족한다. 아래 값은 comparison artifact `latency.max_p95_ms`와 `latency.cold_diagnostics_ns`에서 옮겼다(RTX 4090 reference profile, K = 1/3/5 중 최대 p95).

| | DENSE | HYBRID | HYBRID_RERANK |
|---|---|---|---|
| warm retrieval p95 최대 (ms) | 18.45 | 18.79 | 35.22 |
| DENSE 대비 | — | +0.34 ms (약 +1.9 %) | +16.77 ms (약 +91 %) |
| HYBRID 대비 | — | — | +16.43 ms (약 +87 %) |
| 추가되는 cold 비용 | — | 없음(측정상 `model_load` 동일 수준) | `reranker_load` 약 1.43 s, 첫 retrieval 약 87 ms(DENSE 약 22 ms) |

- HYBRID의 latency 비용은 사실상 무시할 수준이다. HYBRID를 채택하지 않은 이유는 latency가 아니라 **품질 이득이 측정되지 않았기 때문**이다.
- HYBRID_RERANK는 warm p95를 DENSE의 약 2배로 올린다. 여전히 100 ms 안이므로 품질 이득이 있었다면 수용 가능한 비용이었다. 이득이 없었으므로 이 비용은 정당화되지 않는다.
- 이 latency는 `retrieval@k`(query embedding 포함, generation 제외) 기준이며 end-to-end 응답 시간이 아니다. 다른 GPU / CPU 환경이나 더 큰 corpus에 대한 값이 아니다.

---

# 7. Benchmark Limitations

이 결정은 아래 한계 안에서만 유효하다. **현재 결과를 일반적 retrieval 우열로 해석하면 안 된다.**

1. **Evaluable query가 12개다.** Golden Dataset이 작다. item 하나가 8.33 pp이므로 Dense와 Hybrid의 Sufficiency@1 차이(0.0833)는 item 한 개의 변화에 해당하고, 소수 query의 변화에 민감하다.
2. **pilot corpus가 작다.** `pilot-v0.1`은 소수 문서로 구성된 corpus다. 문서 수가 크게 늘었을 때의 ranking은 측정되지 않았다.
3. **Sufficiency@3 / @5가 포화되었다.** 세 method 모두 1.0000이다. 이 benchmark는 "Top-3 안에 필요한 evidence가 들어오는가" 수준에서 method 간 차이를 충분히 분리하지 못한다. Sufficiency 기준의 변별은 Top-1 순서(Sufficiency@1, MRR)에서만 나타났고, 그 근거 item 수가 적다.
4. **어려운 lexical 조건을 충분히 포함하지 않는다.** 약어·구어체, 사용자 표현과 공식 문서 표현의 큰 불일치 같은 조건은 Hybrid(sparse leg)가 이득을 낼 수 있는 영역이지만 현재 Golden이 이를 충분히 다루는지 이 결정은 검증하지 않았다.
5. **학사일정 문서 구조의 한계가 있다.** 학사일정 개정판 문서(`academic-calendar-2026-0409` / `-0618`)는 동일 passage를 공유하며, comparison artifact는 gd-005에서 evidence와 non-evidence를 passage 수준에서 구별할 수 없다고 기록한다(`structural_limitations`). 버전 판별은 protocol §1.4가 이 benchmark의 답 범위 밖으로 둔 항목이다.
6. **일반화 금지.** 이 결과는 다른 corpus, 다른 Golden, 다른 tokenizer / `k1` / `b` / RRF `k` / `candidate_depth` / reranker 설정, 다른 embedding에 대해 아무것도 말하지 않는다. protocol §1.4가 이런 값의 production-scale 최적화를 이 benchmark의 답 범위 밖으로 둔다.
7. **retrieval 단계만 다룬다.** generation / answer 품질은 이 결정의 근거에 들어 있지 않다.

---

# 8. Re-evaluation Conditions

Hybrid와 Reranker는 폐기하지 않는다. 아래 중 하나가 성립하면 같은 protocol 구조(또는 그 개정판)로 DENSE / HYBRID / HYBRID_RERANK를 다시 비교하고, 그 결과로 이 ADR의 결정을 유지하거나 개정한다. **수치 threshold는 이 ADR이 새로 만들지 않는다.** 필요한 기준은 재평가 시점의 protocol이 정한다.

**Golden Dataset이 의미 있게 확장되었을 때**

- 평가 가능한 query 수가 늘어 item 하나의 비중이 현재(8.33 pp)보다 충분히 작아졌을 때
- Sufficiency@3 / @5의 포화가 완화되어 method 간 Top-K 차이가 분리되기 시작했을 때

**Hard slice가 추가되었을 때**

| slice | 예 |
|---|---|
| 약어 / 구어체 | 긱사 ↔ 기숙사, 현체 ↔ 현장체험학습 |
| lexical mismatch | 사용자 표현과 공식 문서 표현이 크게 다른 질문 |
| 문서 버전 충돌 | 동일 학사일정의 구버전 / 신버전 |
| 유사 문서 | 제목·내용이 비슷하지만 정답 문서는 다른 경우 |
| 최신성 구분 | 이전 공지와 최신 공지가 함께 존재하는 경우 |
| distractor 강화 | 관련 단어는 많지만 정답이 아닌 문서가 있는 경우 |

**Corpus가 달라졌을 때**

- 실제 학교 문서 수가 현재 pilot보다 크게 증가했을 때
- corpus 구성(문서 종류, 파서 지원 범위)이 의미 있게 바뀌었을 때

**운영에서 lexical 실패가 관측되었을 때**

- DENSE가 놓친 query가 사용자 표현과 문서 표현의 lexical 불일치로 설명되는 사례가 누적되었을 때

재평가는 이 ADR의 owner가 새 benchmark 계획을 승인한 뒤 수행한다. 재평가 없이 이 ADR의 default를 바꾸지 않는다.

---

# 9. Consequences

## 9.1 Positive

- 운영 pipeline이 단순하다. 추가 sparse index, fusion, reranker model load가 default 경로에 없다.
- retrieval latency가 낮다. 측정된 warm retrieval p95 최대값은 18.45 ms다.
- 운영 대상(프로세스 내 모델·index)이 적다.
- 현재 benchmark 기준으로 측정된 품질이 가장 좋다.
- Phase 1 baseline과 production default가 일치하므로 Phase 1 통제군이 그대로 production 경로가 된다.

## 9.2 Negative

- lexical signal을 default 경로에서 적극 활용하지 않는다.
- 현재 benchmark가 어려운 lexical mismatch 조건을 충분히 포함하지 않으므로, 이 약점이 있다면 지금은 측정되지 않았다.
- 미래 corpus에서 Hybrid가 이득일 가능성을 이 결정은 배제하지 않는다. 그 경우 이 ADR을 §8에 따라 재평가해야 한다.

## 9.3 코드 상태

- default는 이미 DENSE이므로 **코드 변경이 없다.** `Settings.retrieval_mode`의 기본값은 `RetrievalMode.DENSE`이며 `tests_app/test_retrieval_extension.py::test_the_default_configuration_selects_dense`가 이를 고정한다.
- BM25, RRF, BGE reranker 구현과 benchmark tooling은 그대로 유지한다. `HYBRID` / `HYBRID_RERANK`는 명시적으로 선택할 수 있다(`DASK_RETRIEVAL_MODE`).

---

# 10. Alternatives Not Selected

"영구 폐기"가 아니라 **"현재 production default로 채택하지 않음"**이다.

| 대안 | 채택하지 않은 이유 | 재평가 |
|---|---|---|
| HYBRID | 현재 benchmark에서 DENSE 대비 Sufficiency@1 / MRR이 낮고(pairwise `SIMPLE_PREFERRED`), Sufficiency@3 / @5는 동일해 이득이 측정되지 않았다. sparse index와 fusion 복잡성이 추가된다. | §8 조건 성립 시 |
| HYBRID_RERANK | DENSE 대비 Sufficiency@1 / MRR이 낮고, HYBRID 대비로도 `SIMPLE_PREFERRED`였다. latency가 늘고 reranker model 운영 부담이 추가된다. | §8 조건 성립 시 |

---

# 11. 이 ADR이 소유하지 않는 것

- 세 method의 측정값·비교 규칙 → `phase2-final-retrieval-benchmark-protocol.md`, comparison artifact (M4-7)
- 실행 기록 → Run Manifest (`run-manifest-spec.md`)
- Embedding / Chunking / Search Store → ADR-001 / ADR-002 / ADR-003
- `retrieval_top_k`, `retrieval_candidate_depth` 같은 서비스 파라미터 값
- generation / LLM Provider
