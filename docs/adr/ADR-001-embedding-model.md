# ADR-001 — Embedding Model 선정

# 1. Status

```
Proposed
```

- 작성일: 2026-09-03
- Decision/Rationale/Alternatives 결과표는 **Benchmark Plan v1 Stage2 출력**을 입력으로 확정한다. (TBD가 아니라 대기 중인 의존)
- Accepted 조건: Stage2 순위 + Stage3 interaction check 결과가 나오고, 그에 근거해 Decision 절이 채워질 것.
- 2026-09-17: Stage 2 Frozen Baseline Ranking 실행 완료 (§5.1). Stage 3 interaction check가 아직 수행되지 않았으므로 위 Accepted 조건이 충족되지 않았고, Status는 `Proposed`를 유지한다.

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

---

# 6. Decision

> 입력 대기: Benchmark Plan v1 Stage2 (+ Stage3 interaction check)
>
> Stage 2는 완료되어 결과를 §5.1에 기록했다. Stage 3 interaction check가 남아 있으므로 이 절은 아직 채우지 않는다. Benchmark Plan §6.4는 rank reversal이 없는 경우에도 최종 결정 근거가 Stage 3 실측 조합 데이터여야 한다고 규정한다.

---

# 7. Rationale / Consequences

> 입력 대기: 위 Decision 확정 후 작성

---

# 8. Open Dependencies

이 ADR이 Accepted로 가기 위해 **먼저 닫혀야 하는 것**들.

```
docs/evaluation/retrieval-benchmark-plan.md   DRAFT v0.1 (OQ1~OQ8 해결)
Golden Dataset v1 라벨링                       후보 15개 작성, canonical JSON Schema 대기
question_type taxonomy                         정의 완료 (golden-dataset-spec §2.1)
multi-group pilot 후보                         gd-005 확보, canonical JSON Schema 검증 대기
  → 지표 divergence 후보 구조 확인, 실제 benchmark run 실측은 미완료
Run Manifest spec                              DRAFT v0.1
P0/C0/S0 실제 값                               미확정
  → 존재·역할과 잠정 frozen baseline 규칙은 retrieval-benchmark-plan §5에서 정의 완료
  → 실제 값 = run manifest owner
§4.3 자원 상한 수치                            미확정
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
```
