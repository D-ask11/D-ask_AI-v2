# ADR-001 — Embedding Model 선정

# 1. Status

```
Proposed
```

- 작성일: 2026-09-03
- Decision/Rationale/Alternatives 결과표는 **Benchmark Plan v1 Stage2 출력**을 입력으로 확정한다. (TBD가 아니라 대기 중인 의존)
- Accepted 조건: Stage2 순위 + Stage3 interaction check 결과가 나오고, 그에 근거해 Decision 절이 채워질 것.
- 2026-09-17: Stage 2 Frozen Baseline Ranking 실행 완료 (§5.1). Stage 3 interaction check가 아직 수행되지 않았으므로 위 Accepted 조건이 충족되지 않았고, Status는 `Proposed`를 유지한다.
- 2026-09-25: Stage 3 Embedding × Chunking Interaction Check 실행 완료 (§5.2). 결과에 근거해 §6 Decision을 채웠다. §8의 미해결 의존(§4.3 자원 상한, §3 driver 가중치, Run Manifest)이 남아 있으므로 Status는 `Proposed`를 유지한다.
- 2026-09-26: Run Manifest 의존 해소 — Stage 1~3 run manifest를 기록하고 RM1~RM12 manifest/collection 검증을 통과했다 (§8). 남은 Accepted 조건은 §4.3 자원 상한과 §3 driver 가중치이며, Status는 `Proposed`를 유지한다.

---

# 2. Context

System Architecture §41의 기술 선정 순서에서 **1순위 항목**이다.

```
1. Embedding + Search Store   ← 이 ADR
2. Parsing / Chunking          (ADR-002)
3. LLM Provider
```

Architecture §41은 Embedding ↕ Search Store ↕ Chunking을 조합 단위로 비교하라고 요구한다.
이 ADR은 그중 **Embedding Model** 축을 소유한다.

## 2.1 Scope — 확정: Embedding Model 단독 (2026-09-03)

Architecture §41은 "Embedding + Search Store"를 하나의 항목으로 묶지만, **이 ADR은 Embedding Model 축만 소유한다.**
Search Store는 `ADR-003-search-store.md`로 분리한다.

분리 근거:

- Phase 1 규모는 문서 수십 / chunk 수백~수천 → dense-only에서 **exact search로 충분, ANN 불필요**
- 따라서 store 선택이 retrieval 품질을 거의 결정하지 않음 → 한 ADR에서 같이 평가하면 **동일 효과를 double-count**
- store의 진짜 driver는 품질이 아니라 metadata filtering / 운영 복잡도 / Postgres 통합(pgvector) / Phase 2 hybrid 확장성
- store 핵심 질문은 결이 다르다: **"전용 Vector DB가 필요한가, pgvector면 되는가"**

**§41과의 화해:** §41이 조합 단위 비교를 요구하는 대상은 실제로는 **Embedding ↕ Chunking**의 상호작용이며,
그래서 Benchmark Plan에 Stage3 interaction check가 있다. Search Store는 그 상호작용에 거의 참여하지 않으므로
분리해도 §41의 의도를 깨지 않는다. 다만 §41 문구와는 형식상 어긋나므로 그 판단 근거를 여기 남긴다.

**분리의 대가 (Consequence):** benchmark harness는 어떤 store 위에서든 돌아야 하므로,
embedding 후보 비교 시 store는 **통제 상수로 고정**되어야 한다. P0/C0(baseline parser/chunking)과 같은 층위의
**S0(baseline search store)** 개념이 필요하다. S0의 존재·역할은 retrieval-benchmark-plan owner,
실제 값은 run manifest owner다. → §8 Open Dependencies 참조.

## 2.2 이 ADR이 소유하지 않는 것

- Search Store 제품 선택 (ADR-003)
- parser / chunking 전략 (ADR-002)
- Sufficiency@K 등 metric 정의 (golden-dataset-spec, retrieval-benchmark-plan)
- P0/C0 실제 값 (run manifest)
- Phase 3 local LLM serving 결정

---

# 3. Decision Drivers

Hard constraint가 아니라 **driver**로 다루는 이유: "로컬 실행 가능"을 hard constraint로 박으면
Phase 3의 serving 결정을 Phase 1에 소급 강제하게 된다. 따라서 Stage1 screening에서 API 모델을 떨구지 않는다.

```
D1. Retrieval 품질 (한국어 학교 문서 도메인)
D2. 로컬 실행 가능성
D3. Migration cost (provider 교체 시 재인덱싱 비용, 차원/정규화 차이)
D4. 자원 요구량 (VRAM / RAM / latency)
D5. Phase 2 hybrid retrieval 확장성
D6. 운영 비용 (API 과금 vs 자체 호스팅)
```

→ 가중치 / 우선순위: (미정 — 하원이 채울 것)

---

# 4. Hard Constraints

## 4.1 자원 제약의 정의

"실행 가능성"이라는 모호한 표현 대신 **"로컬로 돌린다면 아래 budget 내"** 로 재정의한다.

- 로컬 후보에만 **조건부** 적용
- API 후보는 이 제약에 대해 **N/A** → 자원 심사 없이 통과 후 품질 평가

즉 대형 모델이 VRAM을 초과하면 *로컬 후보로서* 탈락하는 것이지, 후보군 전체에서 사라지는 게 아니다.

## 4.2 Compute budget — 실측값

측정일 2026-09-03, 개발 환경(WSL2) 기준.

```
GPU        : 없음 (discrete NVIDIA GPU 부재, nvidia-smi 미설치, /dev/nvidia* 없음)
             /dev/dxg 만 존재 = WSL2 GPU paravirt 노드, CUDA 가용 아님
CPU        : Intel Core 5 120U, x86_64, 12 logical CPUs
RAM        : 7.6 GiB total / 4.0 GiB available (WSL2에 할당된 양)
Disk       : 948 GiB free
Python     : 3.14.4
```

**결론: CPU-only.**

주의할 점 (해석 시 반드시 같이 볼 것):

1. RAM 7.6 GiB는 **호스트 실제 메모리가 아니라 WSL2 할당량**이다. `.wslconfig`로 조정 가능하므로
   이 값을 불변 상한으로 취급하면 안 된다. 상한을 근거로 후보를 떨굴 거라면 호스트 사양을 먼저 확정할 것.
2. CPU-only는 로컬 후보의 **품질**이 아니라 **latency**에 불리하다. Stage2에서 드러날 항목이며,
   Stage1 screening에서 latency를 이유로 미리 떨구지 않는다.
3. 이 값은 개발 환경 기준이다. 배포/운영 환경 사양이 달라지면 §8 Revisit Trigger에 해당한다.

## 4.3 확정 필요 (OPEN)

```
[ ] 로컬 후보 VRAM/RAM 상한 수치
[ ] 허용 latency 상한 (인덱싱 / 질의 각각)
[ ] 호스트 실제 사양 확정 여부 (위 1번)
```

---

# 5. Considered Options

Shortlist. 각 항목의 (해결하는 문제 / 내부 동작 / 장단점 / trade-off / 언제 선택·피함)은 비교 시 채운다.

```
O1. BGE-M3
O2. Qwen3-Embedding
O3. Kanana
O4. OpenAI text-embedding-3-large
O5. EmbeddingGemma
```

| Option | 로컬 가능 | 자원 제약 적용 | Stage1 결과 | Stage2 순위 |
|---|---|---|---|---|
| BGE-M3 | | | PASS | 상위 그룹. Qwen3와의 상대 ordering 미확정 (§5.1) |
| Qwen3-Embedding | | | PASS | 상위 그룹. BGE-M3와의 상대 ordering 미확정 (§5.1) |
| Kanana | | | PASS | **Stage 2 leading candidate** (§5.1) |
| OpenAI text-embedding-3-large | N/A (API) | N/A | 미실행 | N/A (Stage 2 미진출) |
| EmbeddingGemma | | | 미실행 | N/A (Stage 2 미진출) |

→ 표 본문: **입력 = Benchmark Plan v1 Stage2**

`로컬 가능` / `자원 제약 적용` 열은 §4.3의 자원 상한이 미확정이므로 비워 둔다. Benchmark Plan §6.1은 확정된 상한이 없을 때 측정값만 기록하고 임의 기준을 만들지 않도록 규정한다.

## 5.1 Stage 2 Frozen Baseline Ranking 결과 (2026-09-17)

Benchmark Plan §6.2가 정의한 Stage 2 실행 **결과 기록**이다. 최종 채택 결정은 §6이 소유하며 이 절이 대신하지 않는다.

### 실행 조건

```
source revision : 7f1b5f19352e31f27652a63096072d27a9cafe00
변수            : Stage 1 PASS 후보 3개 (embedding만)
고정            : P0 / C0 / S0 (Benchmark Plan §5)
평가 대상       : Golden v1 evaluable 12 item
                  (unanswerable gd-010 / gd-011 / gd-014 제외)
corpus          : pilot-v0.1, 7 document, C0 159 chunk
K               : {1, 3, 5}
```

세 run은 동일 source revision, 동일 frozen input identity, 동일 runtime에서 실행되었고 comparable-run invariant 검증을 통과했다.

### Result artifacts

| Candidate | Result artifact | SHA-256 |
|---|---|---|
| BAAI/bge-m3 | `evaluation/results/stage2-bge-m3-7f1b5f19.json` | `078f3b9a60db4a95a6712039b34de2e44763090e08211d6c764201b84ec35c40` |
| Qwen/Qwen3-Embedding-0.6B | `evaluation/results/stage2-qwen3-0-6b-7f1b5f19.json` | `d8810e1922c62db610729eef23147337d86a67a715dfca66636bdab37ebaa218` |
| kakaocorp/kanana-nano-2.1b-embedding | `evaluation/results/stage2-kanana-2-1b-7f1b5f19.json` | `4ff60b729974c1fba8fb1396e47d0385e66f1b16ccb4a7e7aca53b9700b8366a` |

각 artifact는 candidate identity, frozen revision, source revision, frozen input hash, evaluation partition, metric 결과, per-item 결과, ranking evidence, tie diagnostics를 포함한다.

### Metric 결과

Primary ranking metric은 `Sufficiency@K`이고 `Document Recall@K`/`MRR`은 secondary discriminator다 (Benchmark Plan §3 Metric roles, §6.2).

| Metric | BGE-M3 | Qwen3-0.6B | Kanana-nano-2.1B |
|---|---|---|---|
| **Sufficiency@1** (primary) | 8/12 | 9/12 | **10/12** |
| **Sufficiency@3** (primary) | 12/12 | 10/12 | 12/12 |
| **Sufficiency@5** (primary) | 12/12 | 12/12 | 12/12 |
| Document Recall micro@1 | 9/14 | 9/14 | **11/14** |
| Document Recall micro@3 | 14/14 | 10/14 | 14/14 |
| Document Recall micro@5 | 14/14 | 14/14 | 14/14 |
| MRR | 0.8472 | 0.8194 | **0.9444** |
| Quote Hit@1 / @3 / @5 (진단) | 4/4 | 4/4 | 4/4 |

### Stage 2 leading candidate

현재 frozen benchmark 조건에서 **`kakaocorp/kanana-nano-2.1b-embedding`이 Stage 2 evidence에 의해 가장 강하게 지지되는 후보**다. 근거는 primary metric 기준이다.

- `Sufficiency@K`에서 **어떤 K에서도 다른 후보보다 낮지 않으며**, K=1에서 단독 최고(10/12)다. 가중치나 composite score 없이 성립하는 관계다.
- secondary discriminator가 같은 방향이다: `Recall micro@1` 11/14(단독 최고), `micro@3` 14/14(최고 동률), `MRR` 0.9444(단독 최고).
- 실패 item이 1건으로 가장 적고 K=3에서 회복된다.

**BGE-M3와 Qwen3-Embedding-0.6B의 상대 ordering은 현재 evidence로 확정하지 않는다.** primary metric이 K에 따라 역전되기 때문이다 — `Sufficiency@1`은 Qwen3(9/12) > BGE(8/12), `Sufficiency@3`은 BGE(12/12) > Qwen3(10/12), K=5는 동률이다. Benchmark Plan은 서로 다른 K의 primary metric을 가로질러 단일 순위를 만드는 규칙을 정의하지 않으며, secondary metric으로 primary를 뒤집지 않는다(§3 Metric roles).

이 기록은 §1이 기다리던 "Stage2 순위" 입력이다. Stage 3 interaction check 전이므로 **최종 채택이 아니다.**

### Confidence: MODERATE

metric 격차의 크기가 아니라 evidence coverage와 robustness 기준이다.

- 우위 방향이 primary·secondary 전 지표에서 일치하고 상충 지표가 없다.
- 그러나 후보를 구분한 evidence가 12 item 중 5 item에 한정되고, 그 5건이 모두 동일한 corpus cluster(`academic-calendar` 개정본)에서 나왔다.
- 관측된 최대 격차가 item 2건 규모다 (Sufficiency 1건 = 8.33pp).
- Kanana가 per-item 수준에서 모든 후보를 지배하지는 않는다 (gd-004는 Qwen3만 rank 1로 해결).

### Limitations

이 결과의 해석 범위를 제한하는 사항이다. 아래 항목은 현재 Golden/corpus를 수정할 근거가 아니다.

- Golden v1 evaluable item이 **12개**다. item 1건이 Sufficiency 8.33pp를 움직인다.
- 후보 간 차이가 발생한 divergent item 5건(gd-001~gd-005)이 **전부 calendar cluster**다.
- 나머지 non-calendar 7건에서는 세 후보 모두 relevant document를 rank 1에 두어 **후보가 구분되지 않는다.**
- **K=5에서 세 후보 모두 포화**(Sufficiency/Recall 전부 최대)하여 K=5는 후보 선택 근거가 되지 못한다.
- **Quote Hit이 candidate discrimination에 기여하지 못한다.** 세 후보 모두 4/4로 동일하고, 적용 item이 4건이며, divergent item에는 측정값이 없다. Benchmark Plan §3.5는 이 지표를 진단용으로만 사용하도록 규정한다.
- calendar corpus에는 `academic-calendar-2026-0409`/`-0618`의 **shared chunk known limitation**이 있다. 두 문서는 19 chunk 중 16 chunk가 byte-identical이어서 document score exact tie가 발생하고, tie-break는 `document_id` lexical ascending이다 (Benchmark Plan §3.1.1). 이번 run에서 이 tie는 12 item 중 10건에 나타났으나, **tie-break 방향이 metric 결과를 바꾼 사례는 0건**이다.

따라서 이 결과가 지지하는 주장은 "현재 D-ask Golden v1 / pilot corpus / frozen Stage 2 조건에서 Kanana가 baseline candidate로 가장 잘 지지된다"까지이며, 일반적인 한국어 또는 RAG 전반의 우열 주장으로 확장하지 않는다.

### Stage 3 progression

Benchmark Plan §6.3은 Stage 2 **상위 2개** 후보를 진출시키고, 2위 cutoff에서 primary metric이 **동률**이면 동률 후보를 모두 진출시키도록 규정한다. BGE-M3와 Qwen3는 동률이 아니라 K에 따라 순위가 역전되는 경우이며, 이 상황의 진출 규칙은 현재 canonical 문서에 정의되어 있지 않다.

```
Stage 3 progression requires confirmation
```

Kanana의 진출은 위 leading candidate 기록에서 직접 따라오지만, 두 번째 진출 후보(또는 세 후보 전원 진출 여부)는 이 ADR이 단독으로 확정하지 않는다. 재검증 조건은 §9를 따른다.

→ 2026-09-25: 세 후보 전원 진출로 실행했다. 사유와 deviation 기록은 §5.2.

## 5.2 Stage 3 Interaction Check 결과 (2026-09-25)

Benchmark Plan §6.3이 정의한 Stage 3 실행 **결과 기록**이다. metric 의미·rank reversal 정의·결정 규칙은 Benchmark Plan(§3, §6.4)이 소유하며 이 절은 재정의하지 않는다. chunking 채택은 ADR-002가 소유한다.

### 실행 조건

```
source revision : b3e914b194f8d04232c9f674b9cf38228c6e8d4f (9 run 모두 clean tree)
변수            : embedding 3개 × chunking C0 / C1 / C2
                  C0 = 800 / overlap 0, C1 = 400 / overlap 0, C2 = 800 / overlap 100
고정            : Stage 2와 동일한 corpus, Golden v1, P0, S0, K = {1, 3, 5}, K_max = 7,
                  evaluation partition (evaluable 12, unanswerable gd-010 / gd-011 / gd-014)
runtime         : NVIDIA GeForce RTX 4090, Python 3.12.14, 9 run 동일 환경
```

### Progression deviation

Benchmark Plan §6.3 기본값은 Stage 2 상위 2개 후보 진출이다. 실제로는 **3개 후보 전원**을 실행했다.

- 사유: §5.1에서 BGE-M3와 Qwen3의 관계가 동률이 아니라 K에 따라 역전되며, 이 경우의 진출 규칙이 canonical 문서에 정의되어 있지 않다. 임의 tie-break로 한 후보를 탈락시키지 않기 위해 상위 집합을 실행했다.
- Plan §6.3에 따라 이 deviation의 canonical 기록은 영향을 받은 run manifest(BGE-M3 / Qwen3 × C0·C1·C2)의 `metadata.deviations`다. Kanana는 기본 규칙으로 진출하므로 해당 manifest에는 기록하지 않는다. 이 절은 결정 맥락의 요약이다.

### C0 reproduction gate

C1/C2 실행 전에 Stage 3 harness가 C0에서 Stage 2 artifact를 재현하는지 확인했다. 세 후보 모두 Sufficiency@K, Document Recall@K, per-item 결과, ranking order, evaluation partition, chunk/document/query 수, boundary tie 결과, frozen input identity가 Stage 2와 동일하다. 차이는 수치 잡음뿐이다.

- raw similarity score 최대 차이: Kanana 8.8e-8, BGE-M3 0, Qwen3 4.1e-7. ranking·tie·metric을 바꾸지 않는다.
- Qwen3 MRR 2 ULP 차이: 동일한 reciprocal rank 입력에 대한 Python 3.10 / 3.12 `sum()` 구현 차이다.

### Result artifacts

| Candidate | C0 | C1 | C2 |
|---|---|---|---|
| kanana-nano-2.1b | `stage3-kanana-2-1b-c0-b3e914b1.json`<br>`86d17eb9a8d0bc9f040def44691dc8a288c88a33b50e39463d0cd6940e7338f8` | `stage3-kanana-2-1b-c1-b3e914b1.json`<br>`4c10a379b96779bb94f6f4440d028a9358016c496915e02e3bc3bfa00e2cc110` | `stage3-kanana-2-1b-c2-b3e914b1.json`<br>`6b6d4c31f6d9487d11a012531ff47c4561064324c12025a879665a07750c33fc` |
| bge-m3 | `stage3-bge-m3-c0-b3e914b1.json`<br>`33d63432b8a97a09073e889d45429a5c30ca7ef72f90f3c3558192f271d75666` | `stage3-bge-m3-c1-b3e914b1.json`<br>`e3c4f94a1e7e40941ef4e5ab7bdb2529e4aff8a4a7a5e3ba91d37a2648a71985` | `stage3-bge-m3-c2-b3e914b1.json`<br>`1bff5e2f8f3cfc32cac227650eaf233ade58c36644069aa923a2d81061d1843d` |
| qwen3-0.6b | `stage3-qwen3-0-6b-c0-b3e914b1.json`<br>`4f88773d5be617645ac1f44fc2e0b4bb75412d41053445f1dc577872415ced2a` | `stage3-qwen3-0-6b-c1-b3e914b1.json`<br>`ca119ca5b8e1f69168577e901ab9f3dbc24105a36e109cfe7606259ade8acdfe` | `stage3-qwen3-0-6b-c2-b3e914b1.json`<br>`2c737914fbe71a3040973e7f16ecc13c80d7a40b91971725c363ebd067bc3600` |

모든 artifact는 `evaluation/results/` 아래에 있으며 `scripts.stage3_runner`로 재생성된다.

### Metric 결과

Sufficiency는 evaluable 12 item, Document Recall micro는 relevant document 14개 기준이다. Quote Hit@1/3/5는 9개 조합 모두 4/4다.

| Embedding | Chunking | Suff@1 | Suff@3 | Suff@5 | Recall@1 | Recall@3 | Recall@5 | MRR |
|---|---|---|---|---|---|---|---|---|
| Kanana | C0 | **10** | **12** | 12 | **11** | **14** | 14 | **0.9444** |
| Kanana | C1 | 8 | **12** | 12 | 9 | 13 | 14 | 0.8472 |
| Kanana | C2 | **10** | **12** | 12 | **11** | **14** | 14 | **0.9444** |
| BGE-M3 | C0 | 8 | **12** | 12 | 9 | **14** | 14 | 0.8472 |
| BGE-M3 | C1 | 8 | 10 | 12 | 9 | 12 | 14 | 0.8403 |
| BGE-M3 | C2 | 9 | 11 | 12 | 10 | 13 | 14 | 0.8889 |
| Qwen3 | C0 | 9 | 10 | 12 | 9 | 10 | 14 | 0.8194 |
| Qwen3 | C1 | 8 | 9 | 12 | 9 | 10 | 14 | 0.8194 |
| Qwen3 | C2 | **10** | 11 | 12 | **11** | 12 | 14 | 0.9375 |

### Chunking config별 embedding 관계

Primary metric `Sufficiency@K`를 K별로 비교한다. K를 가로지르는 composite는 만들지 않는다 (§5.1과 동일한 방식).

| Chunking | Kanana vs BGE-M3 | Kanana vs Qwen3 | BGE-M3 vs Qwen3 |
|---|---|---|---|
| C0 | Kanana ≥ 모든 K, K=1 우위 | Kanana ≥ 모든 K, K=1·3 우위 | K에 따라 역전 |
| C1 | Kanana ≥ 모든 K, K=3 우위 | Kanana ≥ 모든 K, K=3 우위 | BGE-M3 ≥ 모든 K, K=3 우위 (아래 tie 참고) |
| C2 | Kanana ≥ 모든 K, K=1·3 우위 | Kanana ≥ 모든 K, K=3 우위 | Qwen3 ≥ 모든 K, K=1 우위 |

- **Kanana와 관련된 rank reversal(Plan §6.4)은 관찰되지 않았다.** 어느 chunking config에서도 Kanana가 다른 후보보다 낮은 K가 없다. secondary metric(Recall@K, MRR)도 모든 config에서 Kanana가 최고 또는 공동 최고다.
- BGE-M3와 Qwen3의 관계는 chunking에 따라 달라진다 (C1: BGE-M3 우위, C2: Qwen3 우위). Stage 2에서 두 후보의 순위가 확정되지 않았으므로 Plan §6.4 정의상 reversal은 아니지만, embedding × chunking interaction이 실제로 존재함을 보여 준다. MRR은 C0 BGE-M3 > Qwen3에서 C2 Qwen3 > BGE-M3로 뒤집힌다.
- BGE-M3 C1의 우위는 exact tie 1건에 의존한다. gd-003 K=1에서 `academic-calendar-2026-0223`(gold)과 `-0312`가 동일 score이며 tie-break(`document_id` lexical ascending)가 gold를 앞에 둔다. 반대 방향이면 BGE-M3 C1 Suff@1은 7이 된다.

### Item-level 관찰

- 후보·config 간 primary 차이는 1건(BGE-M3 C1 gd-007)을 제외하고 모두 calendar cluster(gd-001~gd-005)에서 발생했다.
- non-calendar 7 item은 63개 (item, 조합) 중 62개에서 relevant document가 rank 1이다.
- `academic-calendar-2026-0409` / `-0618` shared chunk limitation은 모든 config에서 유지된다. byte-identical chunk는 C0 16/19, C1 31/37, C2 18/21이다.
- Kanana는 모든 config에서 calendar Suff@3 5/5이며, config 간 변화는 K=1에서만 나타난다.

### Confidence: MODERATE

Kanana 우위의 방향은 세 chunking config와 primary·secondary 전 지표에서 일치한다. 그러나 §5.1의 Limitations가 그대로 적용된다. 차이는 12 item 중 소수 item(대부분 calendar 5건)에서 나오고, item 1건이 Sufficiency 8.33pp를 움직인다. 이 결과는 현재 Golden v1 / pilot corpus 조건에서의 관계이며, Kanana가 일반적으로 BGE-M3 / Qwen3보다 우수하다는 주장으로 확장하지 않는다.

---

# 6. Decision

2026-09-25 결정 (Stage 2 §5.1 + Stage 3 §5.2 근거):

```
Embedding model : kakaocorp/kanana-nano-2.1b-embedding
revision        : scripts/stage1_candidates.py의 canonical candidate config 값
                  (32c1bcca1456e32614f23095f8489f2b2a6153f3)
근거 조합       : (Kanana, C0) — Stage 3에서 실제로 함께 측정된 pair
```

chunking 채택(C0)은 ADR-002가 소유한다. 이 ADR은 embedding 축만 결정한다.

Status는 `Proposed`를 유지한다 (§1). 이 Decision은 retrieval 품질 evidence에 근거한 embedding 선택이며, §4.3 자원 상한과 §3 driver 가중치가 정해지기 전까지 Accepted로 올리지 않는다.

---

# 7. Rationale / Consequences

## 7.1 Rationale

선택 근거는 단일 최고 점수가 아니라 **chunking intervention 전체에서 Stage 2 결론이 유지되었다**는 점이다 (§5.2).

- C0 / C1 / C2 어느 config에서도 Kanana는 `Sufficiency@K`로 다른 후보에 뒤지는 K가 없고, 각 config에서 적어도 하나의 K에서 우위다.
- Kanana와 관련된 rank reversal(Benchmark Plan §6.4)이 없다.
- secondary metric(Recall@K, MRR)도 모든 config에서 최고 또는 공동 최고로 같은 방향이다.

Benchmark Plan §6.4는 reversal이 없어도 최종 근거가 Stage 3 실측 조합이어야 한다고 규정한다. 이 결정의 근거는 실측 pair (Kanana, C0)이다.

## 7.2 Consequences

- M2 service baseline의 embedding(Stage 2 leading candidate)과 이 결정이 일치하므로 adapter 교체는 필요하지 않다.
- 결정은 pair 단위 evidence에 근거한다. ADR-002의 chunking 결정이 바뀌면 이 결정도 다시 검토한다 (§9 T6).
- Stage 2/3 품질 evidence는 RTX 4090에서 측정했다. §4.2 개발 환경은 CPU-only이며, D2(로컬 실행 가능성)·D4(자원 요구량)는 아직 평가하지 않았다.
- 한계: 차이 대부분이 calendar 5 item에서 발생했고, non-calendar item은 변별력이 낮으며, `0409`/`0618` shared chunk limitation이 남아 있다 (§5.1 Limitations, §5.2). 다른 corpus/domain으로 일반화하지 않는다.

---

# 8. Open Dependencies

이 ADR이 Accepted로 가기 위해 **먼저 닫혀야 하는 것**들.

```
docs/evaluation/retrieval-benchmark-plan.md   DRAFT v0.1 (OQ1~OQ8 해결)
Golden Dataset v1 라벨링                       15 item 게시, canonical 검증 통과
question_type taxonomy                         정의 완료 (golden-dataset-spec §2.1)
multi-group pilot 후보                         gd-005, Stage 2/3에서 실측 완료
Stage 2 / Stage 3 실측                         완료 (§5.1, §5.2)
Run Manifest spec                              DRAFT v0.1, validator 구현 (scripts/run_manifest.py)
  → Stage 1~3 run manifest 15개(evaluation/manifests/), RM1~RM12 manifest/collection 검증 통과
P0/C0/S0 실제 값                               run manifest와 result artifact에 frozen 값으로 기록됨
  → chunking 채택은 ADR-002, search store 채택은 ADR-003
§4.3 자원 상한 수치                            미확정  ← Accepted 전 해소 필요
§3 driver 가중치                               미정    ← Accepted 전 해소 필요
```

의존 방향: `golden-dataset-spec → retrieval-benchmark-plan → ADR-001` (역참조 없음)

---

# 9. Revisit Triggers

아래 중 하나가 발생하면 이 ADR을 다시 연다.

```
T1. Phase 2 hybrid retrieval 도입 → sparse/dense 조합 요구가 embedding 선택을 바꾸는 경우
T2. Phase 3 local LLM serving 도입으로 GPU가 확보되어 §4.2 compute budget이 무효화되는 경우
T3. corpus 규모가 exact search 가정을 깨는 수준으로 증가 → §2.1 분리 근거의 전제가 무너짐.
    store 재검토는 ADR-003 소관이지만, ANN 도입이 embedding 차원/정규화 선택에 영향을 주면 이 ADR도 다시 연다
T4. Golden Dataset v2.0 (annotation/metric semantics 변경) → re-baseline 필요, 기존 점수 직접 비교 금지
T5. 선택한 provider의 모델 deprecation 또는 과금 정책 변경
T6. ADR-002의 chunking 결정이 C0에서 바뀜 → §6 근거 pair가 달라짐 (Benchmark Plan §6.4)
```
