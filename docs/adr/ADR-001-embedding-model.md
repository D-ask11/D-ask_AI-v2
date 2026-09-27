# ADR-001 — Embedding Model 선정

# 1. Status

```
Accepted (2026-09-26)
```

- 작성일: 2026-09-03
- Decision/Rationale/Alternatives 결과표는 **Benchmark Plan v1 Stage2 출력**을 입력으로 확정한다. (TBD가 아니라 대기 중인 의존)
- Accepted 조건: Stage2 순위 + Stage3 interaction check 결과가 나오고, 그에 근거해 Decision 절이 채워질 것.
- 2026-09-17: Stage 2 Frozen Baseline Ranking 실행 완료 (§5.1). Stage 3 interaction check가 아직 수행되지 않았으므로 위 Accepted 조건이 충족되지 않았고, Status는 `Proposed`를 유지한다.
- 2026-09-25: Stage 3 Embedding × Chunking Interaction Check 실행 완료 (§5.2). 결과에 근거해 §6 Decision을 채웠다. §8의 미해결 의존(§4.3 자원 상한, §3 driver 가중치, Run Manifest)이 남아 있으므로 Status는 `Proposed`를 유지한다.
- 2026-09-26: Run Manifest 의존 해소 — Stage 1~3 run manifest를 기록하고 RM1~RM12 manifest/collection 검증을 통과했다 (§8). 남은 Accepted 조건은 §4.3 자원 상한과 §3 driver 가중치이며, Status는 `Proposed`를 유지한다.
- 2026-09-26: 세 후보의 service retrieval path latency/resource를 동일 protocol로 관측했다 (§4.4). 이는 측정값이며 상한이 아니다. §4.3 상한은 target deployment 환경과 service latency 목표를 정하는 owner가 없어 여전히 OPEN이고, §3 우선순위도 미정이므로 Status는 `Proposed`를 유지한다.
- 2026-09-26: owner decision(하원)을 적용했다. §3 decision rule(lexicographic + constraint), §4.5 reference deployment profile, warm GPU retrieval p95 <= 100 ms target, reference profile feasibility 기준의 resource 판정이다. rule 적용 결과 Kanana가 선택된다(§6.1). §4.3의 **인덱싱 latency 상한**은 owner decision이 없어 OPEN이므로 Status는 `Proposed`를 유지한다.
- 2026-09-26: 마지막 owner decision 두 가지를 적용했다. (1) indexing latency에 수치 상한을 두지 않고, reference profile에서 canonical pilot corpus 전체를 indexing할 수 있는지를 feasibility 조건으로 쓴다(§4.3, §4.5). (2) quality tie 정의를 승인했다(§3). §8의 Accepted blocker가 모두 닫혀 **Status를 `Accepted`로 변경**했다. 의미와 범위는 §6.3이다.
- 2026-09-26: 운영 측정을 `retrieval-latency-v0.2`로 다시 측정했다. v0.1은 environment metadata를 먼저 수집해 cold boundary(runtime import, CUDA init)가 오염되어 있었으므로 폐기했다. §4.4와 §4.5는 v0.2 CUDA 3 artifact 기준으로 갱신했다. Qwen3 / CPU는 host kernel fault로 INCOMPLETE이며, owner 결정으로 재실행하지 않는다. §6.1 판정과 Status `Accepted`는 바뀌지 않았다.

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

→ 가중치 / 우선순위: **owner decision (하원, 2026-09-26)**. numeric weighted score는 쓰지 않고, 아래의 lexicographic + constraint rule을 쓴다.

결정 시점을 밝혀 둔다: 이 rule은 Stage 2/3 품질 결과(§5.1, §5.2)와 §4.4 운영 관측값이 나온 **뒤에** 정해졌다. 그래서 새 composite score를 만들지 않는다. 대신 Benchmark Plan §3이 이미 정한 metric 역할(primary `Sufficiency@K`, secondary `Recall@K`/`MRR`)과 §4.1의 조건부 자원 제약 구조를 순서대로 적용한다.

```
1. Feasibility constraint    D2 로컬 실행 가능성 + D4 자원 요구량
   후보는 §4.5 reference deployment profile에서 실행 가능해야 하고,
   warm retrieval latency target을 만족해야 한다.
   §4.1에 따라 로컬 후보에만 적용하며, API 후보는 N/A다.
2. Primary                   D1 Retrieval 품질
   feasible 후보 사이에서 Sufficiency@K를 K별로 비교한다 (cross-K composite 없음).
   Recall@K와 MRR은 diagnostic / supporting evidence다.
3. Tie-break                 D4 latency·자원, operational simplicity(D3 migration cost, D6 운영 비용)
   2에서 품질이 동률이거나 실질적으로 구분되지 않을 때만 사용한다.
—  D5 Phase 2 hybrid 확장성   Phase 1 선택 rule에는 쓰지 않는다. §9 T1 revisit로 다룬다.
```

"품질 동률"의 적용 기준 (owner decision으로 승인, 2026-09-26): 두 후보의 `Sufficiency@K`가 비교한 모든 K에서 같으면 동률이다. 1~2 item 차이가 작다는 이유만으로 "실질적으로 구분되지 않음"으로 다시 분류하지 않는다. 어느 한 K에서라도 한쪽이 높고 다른 K에서 낮지 않으면 품질 우위로 본다. 두 후보가 K에 따라 역전되면 2만으로는 순서를 정하지 않는다 (§5.1과 같은 처리). 검정력이 작다는 점(1 item = 8.33pp)은 이 기준을 바꾸지 않는다. 그 대신 Confidence(§5.1, §5.2)와 Limitations에 반영한다.

D1~D6의 정의는 위 목록 그대로 유지한다. 이 rule은 driver의 적용 순서만 정한다.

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

## 4.3 확정 필요 (2026-09-26 모두 해소)

```
[x] 로컬 후보 VRAM/RAM 상한 수치
      → owner decision (2026-09-26): 수치 상한을 두지 않는다. 기준은 §4.5 reference
        profile에서 standalone dense retrieval이 실제로 실행 가능하고 benchmark를
        안정적으로 완료했는가(feasibility)다.
[x] 허용 latency 상한 — 질의
      → owner decision (2026-09-26): warm retrieval p95 <= 100 ms. 범위는 §4.5와 같다.
[x] 허용 latency 상한 — 인덱싱
      → owner decision (2026-09-26): 수치 hard ceiling을 두지 않는다. indexing은
        query request latency와 분리된 offline/ingestion 작업이다. 판정 기준은 §4.5
        reference profile에서 canonical pilot corpus 전체를 정상 indexing하는지
        (feasibility)다. §4.4 관측값은 acceptance threshold가 아니다.
[x] 호스트 실제 사양 확정 여부 (위 1번)
      → owner decision (2026-09-26): §4.5 reference deployment profile
```

아래 문단은 owner decision 이전(2026-09-26 §4.4 기록 시점)의 기록이다: 그때는 세 항목 모두 OPEN이었다. §4.4에서 측정 host 사양과 관측값을 확보했지만, 상한은 관측값이 아니라 **target deployment 환경의 허용 범위**여야 했다. 당시 repository에는 그 근거가 없었다. 이후 §4.5의 owner decision이 그 근거를 정했다.

- target deployment hardware: 정의되지 않음. NFR §15는 Deployment 방식을 의도적으로 미확정으로 두고, PRD Phase 3는 "학교 GPU"를 언급만 한다 (사양 없음).
- retrieval latency 목표 / SLO: 없음. NFR §3·NFR-P01/P02는 "Baseline 측정 → 결과 분석 → 목표값 결정" 순서를 요구하며 목표값을 정하지 않았다.
- target concurrency: 없음. NFR-P03은 "Benchmark 이후 결정"이다.

측정 host(RTX 4090 24 GiB, RAM 125 GiB)의 용량을 상한으로 옮겨 쓰지 않는다. 그 host가 배포 대상이라는 근거가 없다.

## 4.4 운영 관측값 (2026-09-26)

**측정값이다. 상한도, 합격 판정도 아니다.** 품질 evidence(§5.1, §5.2)와는 별개의 측정이며 어떤 품질 지표도 다시 계산하지 않았다.

### 측정 대상과 경계

측정 대상은 품질 benchmark harness가 아니라 D-ask **service retrieval path**다 (`wiring.build_embedding` → `bootstrap.bootstrap_index` → `RetrievalService.retrieve`). P0-compatible parser, C0(800/0) chunking, S0-compatible exact search를 쓴다. indexing된 chunk id 집합이 frozen C0 159 chunk와 같은지 검사했다. 12개 query 모두 top-5 문서 순서가 각 후보의 Stage 3 C0 artifact와 일치했고, 20 pass 동안 결과가 결정적이었다.

```
A  query embedding   EmbeddingPort.embed_query(text) → vector
B  search            InMemoryExactSearchIndex.search(vector, k)
C  retrieval         RetrievalService.retrieve(query, top_k=k)   ← 대표 retrieval latency
```

A·B·C는 각각 따로 호출해 측정했다. C에는 계측 코드가 없다. LLM generation latency와 RAG 전체 응답 latency는 이 측정 범위 밖이다.

### Protocol (`retrieval-latency-v0.2`, 측정 전에 고정)

```
query set    Golden v1 Stage 2/3 evaluable 12 item의 query 원문, id 순
K            {1, 3, 5}
warm-up      3 pass (기록하지 않음)
measured     20 pass × 12 query = boundary·K마다 n = 240
timer        perf_counter_ns; CUDA에서는 A·C·cold phase 앞뒤로 torch.cuda.synchronize()
percentile   nearest-rank; outlier는 제거하지 않았고 raw sample을 artifact에 보존
cold / warm  cold phase는 1회씩 따로 기록하고 warm 분포와 섞지 않음
cold 순서    runtime_import → cuda_context_init(CUDA만) → application_import → model_load
             → corpus_load → indexing → first_retrieval_after_ready → warmup → measured
             → environment_metadata (실행 순서는 artifact의 phase_order에 기록)
cold guard   runtime_import는 torch/transformers가 import되지 않은 상태에서만,
             cuda_context_init는 CUDA가 초기화되지 않은 상태에서만 측정 (아니면 run 중단)
process      (후보, device)마다 새 process 1개, single request, 동시성 없음
resource     host: VmRSS / VmHWM (phase마다 clear_refs로 reset)
             CUDA: torch allocated/reserved peak (phase마다 reset), nvidia-smi process 사용량 (context 포함)
```

**v0.1 폐기 사유.** v0.1은 environment metadata를 cold phase보다 먼저 수집했다. 이 수집은 torch/transformers를 import하고 CUDA를 초기화한다(`torch.backends.cudnn.version()`, `get_device_name`). 그래서 v0.1의 `runtime_import`와 `cuda_context_init`는 cold 값이 아니었다. v0.2는 cold boundary만 고쳤고, warm A/B/C 측정 코드와 protocol 값은 v0.1과 동일하다. v0.1 artifact와 수치는 폐기했으며 어떤 판정에도 쓰지 않는다.

세 후보를 모두 측정한 이유: D4(VRAM/RAM/latency)는 이미 선택된 후보만 확인하는 acceptance gate가 아니라 **decision driver**다(§3). Kanana만 측정하면 D4로 후보를 비교할 수 없다.

### Evidence 역할

- **CUDA 3 run (Kanana / BGE-M3 / Qwen3)**: §4.5 reference profile(RTX 4090, CUDA, warm, single request)의 canonical operational evidence. §4.5 판정과 §6.1이 쓰는 값이다.
- **CPU run (Kanana / BGE-M3)**: informational evidence다. CPU-only 배포는 Accepted 범위 밖이며(§6.3), 어떤 판정에도 쓰지 않는다.
- **Qwen3 / CPU**: `INCOMPLETE — host kernel fault during measurement` (아래 incident). 값을 채우지 않고, v0.1 값으로 대체하지도 않는다.

### 환경

```
CPU     Intel Core i9-13900K (32 logical), RAM 125 GiB
GPU     NVIDIA GeForce RTX 4090 24 GiB, driver 595.91.07
runtime Linux 6.8 / Python 3.12.14 / torch 2.14.0+cu130 / transformers 4.57.6 / NumPy 2.5.3 (uv.lock)
dtype   float32, eager attention, batch-one (frozen candidate contract)
CPU run torch 기본 thread 24
측정    2026-09-26 04:13–04:24 UTC
```

이 host는 §4.2의 개발 환경(WSL2 CPU-only)과 다르다. Benchmark Plan §5.3에 따라 다른 hardware의 latency와 직접 비교하지 않는다.

### Warm retrieval latency (C, top_k = 5, n = 240, ms)

| 후보 | device | 역할 | p50 | p95 | p99* | mean | max |
|---|---|---|---|---|---|---|---|
| Kanana-nano-2.1B | CUDA | canonical | 15.02 | 18.11 | 18.15 | 15.81 | 18.25 |
| BGE-M3 | CUDA | canonical | 4.31 | 4.42 | 4.49 | 4.33 | 5.27 |
| Qwen3-0.6B | CUDA | canonical | 9.73 | 10.05 | 10.35 | 9.79 | 10.83 |
| Kanana-nano-2.1B | CPU | informational | 319.49 | 364.91 | 377.10 | 317.24 | 396.98 |
| BGE-M3 | CPU | informational | 48.84 | 70.13 | 74.53 | 52.43 | 81.64 |
| Qwen3-0.6B | CPU | — | INCOMPLETE — host kernel fault during measurement | | | | |

\* p99의 tail에 해당하는 sample은 2개뿐이다(n = 240). 안정적인 추정치로 쓰지 않는다.

C는 대부분 A(query embedding)다. B(exact search, 159 chunk)는 모든 run에서 p95 0.5 ms 미만이고, K에 따른 C의 차이는 잡음 수준이다. K = 1/3 값과 A/B 분포는 artifact에 있다.

### Cold start와 indexing (1회 관측, ms)

| 후보 | device | runtime import | CUDA context init | application import | model load | indexing (7문서, 159 chunk) | 그중 document embedding | 첫 retrieval |
|---|---|---|---|---|---|---|---|---|
| Kanana | CUDA | 1,026.5 | 138.8 | 17.6 | 2,068.6 | 5,529.8 | 5,094 | 21.3 |
| BGE-M3 | CUDA | 1,032.1 | 108.5 | 17.4 | 1,153.7 | 1,539.6 | 1,109 | 5.2 |
| Qwen3 | CUDA | 1,021.1 | 108.8 | 17.7 | 980.1 | 3,245.5 | 2,756 | 10.9 |
| Kanana | CPU | 1,015.4 | — | 17.1 | 1,328.5 | 134,833.9 | 134,387 | 355.4 |
| BGE-M3 | CPU | 1,035.5 | — | 16.6 | 915.0 | 19,655.3 | 19,192 | 56.9 |
| Qwen3 | CPU | INCOMPLETE | — | | | | | |

- `runtime import`: torch와 transformers를 아직 import하지 않은 process에서 두 package를 import하는 시간.
- `CUDA context init`: runtime import 직후, CUDA가 초기화되지 않은 상태에서 `torch.cuda.init()` + `torch.cuda.synchronize()`에 걸린 시간.
- `application import`: runner가 호출하는 dask module의 import 시간.
- `model load`: `wiring.build_embedding(settings)`.
- `indexing`: `bootstrap.bootstrap_index`(parse, chunk, embed, index, mark_ready).

cold 값은 요청 latency가 아니다. 서비스 기동 시 1회 발생하며, 기동 시간에는 corpus indexing이 더해진다 (`docs/m2-service-baseline.md`: index는 process memory에만 있다).

### Resource (process 단위, GiB)

| 후보 | device | host RSS peak (load 중) | host RSS steady | CUDA peak allocated | CUDA peak reserved | GPU process 사용량 (context 포함, steady) |
|---|---|---|---|---|---|---|
| Kanana | CUDA | 12.57 | 2.79 | 8.02 | 8.26 | 8.71 |
| BGE-M3 | CUDA | 2.87 | 1.37 | 2.16 | 2.19 | 2.64 |
| Qwen3 | CUDA | 4.08 | 2.45 | 2.31 | 2.38 | 2.82 |
| Kanana | CPU | 12.48 | 8.89 | — | — | — |
| BGE-M3 | CPU | 2.39 | 2.33 | — | — | — |
| Qwen3 | CPU | INCOMPLETE | | — | — | — |

Kanana의 host RSS peak(약 12.6 GiB)는 float32 weight를 load하는 동안 발생한다. §4.2의 개발 환경 RAM(7.6 GiB)을 넘는 값이지만, §4.2 주의 1에 따라 이 값을 근거로 판정하지 않는다.

### Artifacts (v0.2)

runner는 `scripts/retrieval_latency.py`(sha256 `c4b2959c…`)다. 존재하는 artifact 5개는 다음과 같다.

| artifact | 역할 | sha256 |
|---|---|---|
| `evaluation/results/retrieval-latency-kanana-2-1b-cuda-009b592b.json` | canonical | `716f1a62f69fafedff5ad0b4a40d93f9cc8c5929f16757e7d4363707bbda148d` |
| `evaluation/results/retrieval-latency-bge-m3-cuda-009b592b.json` | canonical | `52372355687f9e9bfb10dcc5a06f4aebf389fbe10914ab64772d77975c812ba9` |
| `evaluation/results/retrieval-latency-qwen3-0-6b-cuda-009b592b.json` | canonical | `75369dc996bc3303ab4a00bcce78fd050baab77962ba17ef592dede99632d492` |
| `evaluation/results/retrieval-latency-kanana-2-1b-cpu-009b592b.json` | informational | `de6b3cfabadc3e4c9744d774f7f68e242af7cd5db530856fb38cbd2323b618ec` |
| `evaluation/results/retrieval-latency-bge-m3-cpu-009b592b.json` | informational | `4d5a9492d0f9b9bd2780ce089537efa347bddcaf33e59c59bd4760a95b376755` |

- source revision `009b592bdbaa4f9119210b623f20fde83dca4647`.
- **working tree dirty.** 측정 당시의 모든 변경은 `evaluation/results/retrieval-latency-009b592b.dirty.patch`(sha256 `7fab52fcd6f6b47c8595c034363decbcfbe9082f844f9d4dc2e8c86eaea3f4cc`)에 기록했다. `009b592b`에 이 patch를 적용하면 runner와 test가 byte-identical하게 재구성된다. 이 ADR 절은 측정 뒤에 수정되었으므로 patch와 다르다.
- 5개 artifact 모두 protocol v0.2, `phase_order` contract와 cold precondition 충족, 같은 patch·runner hash, n = 240, 159 chunk를 만족한다. CUDA 3개는 12 query 모두 20 pass 동안 결정적이었고, Stage 3 C0 ranking과 일치했다.
- 이 측정은 Run Manifest가 아니다. Run Manifest Spec의 `stage` enum(STAGE_1..3)에 운영 측정 stage가 없고, stage를 정의하는 Benchmark Plan은 hash-pinned 상태다. latency protocol의 canonical owner도 없다.

### Incident — Qwen3 / CPU (2026-09-26)

**Verified**

- 2026-09-26 13:24:28 KST(04:24:28 UTC)에 kernel이 `python` task(TID 186739)에 대해 `Corrupted page table at address 2d969020` / `Bad pagetable: 000f [#1]`를 기록했다. Qwen3 / CPU run이 시작된 04:24:11 UTC로부터 17초 뒤다.
- Qwen3 / CPU runner는 정상 완료되지 않았다. PASS/FAILED 출력과 traceback 없이 멈춰 있다가, 약 6분 뒤 실행 session이 종료될 때 함께 종료되었다.
- result artifact는 생성되지 않았다. 임시 파일도, 다른 이름이나 경로의 파일도 없다.
- 같은 시간대에 OOM evidence는 없다. kernel log에 `oom` / `Killed process` 기록이 없었고, host memory는 여유가 있었다.
- owner가 이 run을 재실행하지 않기로 결정했다(2026-09-26).
- 나머지 5개 run은 이 fault 이전에 완료되었고, 위 integrity 검사를 모두 통과했다.

**Unverified**

- 원인이 hardware, memory 또는 CPU instability일 가능성이 있다. PTE에 reserved bit가 set되어 있었다. 확인되지 않았으며, 이 ADR은 원인을 단정하지 않는다.
- supporting observation(관련성 미확인): 같은 host에서 2026-09-23과 2026-09-26 09:27에 `python3.12` general protection fault가 기록되었다.
- fault가 난 task가 runner process의 thread였는지는 process 종료 후 확인할 수 없다.

### 이 관측이 결정하지 않는 것

- 상한이나 target. 이는 §4.5의 owner decision이 정한다. 관측값 자체는 상한이 아니다.
- 후보 간 채택 순위. 순위는 §3 rule을 §6.1에서 적용해 정한다.
- 동시성 / 부하 성능 (NFR-P03), production traffic에서의 성능, 다른 hardware에서의 성능, RAG 전체 latency

## 4.5 Reference deployment profile과 feasibility 판정 (owner decision, 2026-09-26)

### Reference deployment profile

```
GPU        NVIDIA RTX 4090 24 GiB
Host RAM   128 GiB class (측정 host MemTotal 125.5 GiB)
배치       single node, embedding + exact search in-process
측정 조건  warm retrieval, single request
```

이 profile은 **Phase 1 embedding decision을 검증하기 위한 기준 환경**이다. D-ask의 영구적인 production hardware requirement가 아니다. 이 profile이 바뀌면 §9 T7로 이 ADR을 다시 연다. §4.2의 WSL2 CPU-only 값은 개발 환경 snapshot으로 남긴다. decision 기준 환경은 이 절이 정한다.

### Retrieval latency target

```
warm GPU retrieval p95 <= 100 ms
boundary : query → query embedding → exact search → top-K retrieval result
           (§4.4 C, RetrievalService.retrieve)
scope    : CUDA / warm / single request / Golden v1 + pilot corpus 규모 (7 문서, 159 chunk)
```

이 target은 concurrency/load SLO가 아니다(NFR-P03 미수행). RAG 전체 응답 latency, generation latency, cold start, indexing latency에도 적용하지 않는다. CPU 관측값(§4.4)은 참고 정보이며 이 target의 적용 대상이 아니다.

### Indexing feasibility

indexing에는 수치 hard ceiling을 두지 않는다(owner decision). indexing은 query request latency와 분리된 offline/ingestion 작업으로 다룬다. 판정 기준은 reference profile에서 canonical pilot corpus 전체를 정상적으로 indexing하는지다.

| 후보 | 7 문서 / 159 chunk indexing 완료 | CUDA indexing 관측값 (v0.2, threshold 아님) | 판정 |
|---|---|---|---|
| Kanana | 예 (chunk id 집합 = frozen C0) | 약 5.5 s | PASS |
| BGE-M3 | 예 | 약 1.5 s | PASS |
| Qwen3 | 예 | 약 3.2 s | PASS |

이 관측값을 근거로 "≤ 6 s" 같은 사후 상한을 만들지 않는다. §9 T11의 조건이 생기면 indexing latency/throughput 기준을 새로 정의한다.

### Feasibility 판정 (§3 rule의 1단계)

§4.4의 v0.2 CUDA canonical artifact 값이다. p95는 K = 1 / 3 / 5 중 가장 큰 값이다.

| 후보 | warm retrieval p95 max (ms) | ≤ 100 ms | GPU process 사용량 | CUDA peak alloc / reserved | host RSS steady / load peak | benchmark 완료 | Feasible |
|---|---|---|---|---|---|---|---|
| Kanana | 18.58 | 예 | 8.71 GiB | 8.02 / 8.26 GiB | 2.79 / 12.57 GiB | 예, 결정적 | **예** |
| BGE-M3 | 4.42 | 예 | 2.64 GiB | 2.16 / 2.19 GiB | 1.37 / 2.87 GiB | 예, 결정적 | **예** |
| Qwen3 | 10.09 | 예 | 2.82 GiB | 2.31 / 2.38 GiB | 2.45 / 4.08 GiB | 예, 결정적 | **예** |

- resource 판정은 수치 상한이 아니라 feasibility evidence다. 각 후보는 reference profile에서 model load, 159 chunk indexing, 20 pass warm retrieval을 오류 없이 완료했다. 결과는 pass 간 결정적이었고, Stage 3 C0 ranking과 일치했다.
- 관측값에서 사후적으로 VRAM/RAM 상한 수치를 만들지 않는다.
- feasibility는 **standalone** dense retrieval에 대한 것이다. GPU를 embedding model 혼자 쓰는 조건이다.

### Phase 3 co-location

Local LLM Serving(Phase 3)에서 embedding model과 LLM을 같은 RTX 4090에 함께 올리면 VRAM 경쟁이 생길 수 있다. Kanana는 standalone에서 GPU process 기준 8.71 GiB를 쓴다. 이 ADR의 feasibility 판정은 co-location을 검증하지 않았다.

**Local LLM + embedding GPU co-location feasibility must be re-evaluated in Phase 3.** (§9 T8)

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
| BGE-M3 | 예 (§4.5) | 적용, feasible | PASS | 상위 그룹. Qwen3와의 상대 ordering 미확정 (§5.1) |
| Qwen3-Embedding | 예 (§4.5) | 적용, feasible | PASS | 상위 그룹. BGE-M3와의 상대 ordering 미확정 (§5.1) |
| Kanana | 예 (§4.5) | 적용, feasible | PASS | **Stage 2 leading candidate** (§5.1) |
| OpenAI text-embedding-3-large | N/A (API) | N/A | 미실행 | N/A (Stage 2 미진출) |
| EmbeddingGemma | 미평가 | 미평가 | 미실행 | N/A (Stage 2 미진출) |

→ 표 본문: **입력 = Benchmark Plan v1 Stage2**

`로컬 가능` / `자원 제약 적용` 열은 2026-09-26 owner decision(§4.5 reference profile과 feasibility 판정)을 기준으로 채웠다. 그 전까지는 §4.3이 미확정이어서 비워 두었다.

O4 / O5는 shortlist에만 있고 Stage 1 후보로 등록된 적이 없다(`scripts/stage1_candidates.py`: "The three configurations below were explicitly selected for Stage 1"). 등록하지 않은 사유는 기록되어 있지 않다. 따라서 §6의 선택은 **평가된 세 후보 중에서** 한 선택이며, O4 / O5보다 낫다는 evidence는 없다.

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

## 6.1 §3 decision rule 적용 (2026-09-26)

**1단계 — Feasibility (D2, D4).** 세 후보 모두 §4.5 reference profile에서 feasible이다. v0.2 CUDA 기준 warm retrieval p95 최댓값은 Kanana 18.58 ms, BGE-M3 4.42 ms, Qwen3 10.09 ms로 모두 100 ms 이하다. 세 후보 모두 standalone 실행을 완료했다. 탈락한 후보는 없다.

**2단계 — Primary 품질 (D1).** feasible 후보 사이에서 `Sufficiency@K`를 K별로 비교했다. 아래는 published artifact에서 다시 계산한 값이다 (K = 1 / 3 / 5, 분모 12).

| 조건 | Kanana | BGE-M3 | Qwen3 | Kanana vs BGE-M3 | Kanana vs Qwen3 |
|---|---|---|---|---|---|
| Stage 2 (C0) | 10 / 12 / 12 | 8 / 12 / 12 | 9 / 10 / 12 | 모든 K ≥, K=1 > | 모든 K ≥, K=1·3 > |
| Stage 3 C0 | 10 / 12 / 12 | 8 / 12 / 12 | 9 / 10 / 12 | 모든 K ≥, K=1 > | 모든 K ≥, K=1·3 > |
| Stage 3 C1 | 8 / 12 / 12 | 8 / 10 / 12 | 8 / 9 / 12 | 모든 K ≥, K=3 > | 모든 K ≥, K=3 > |
| Stage 3 C2 | 10 / 12 / 12 | 9 / 11 / 12 | 10 / 11 / 12 | 모든 K ≥, K=1·3 > | 모든 K ≥, K=3 > |

Kanana는 모든 조건에서 두 후보보다 어떤 K에서도 낮지 않고, 적어도 하나의 K에서 높다. §3 기준으로 품질 동률도 역전도 아니므로 Kanana가 선택된다. 결정 근거 pair는 (Kanana, C0)이다. `Recall@K`와 `MRR`도 같은 방향이다(§5.1, §5.2). 이 두 지표는 supporting evidence로만 쓰고 순서를 정하는 데 쓰지 않았다.

**3단계 — Tie-break.** 2단계에서 동률이 없으므로 적용하지 않는다. latency와 자원에서는 BGE-M3와 Qwen3가 Kanana보다 가볍다(§4.4). 하지만 §3 rule에서 이 차이는 tie-break로만 쓰인다.

**미선택 후보.**

- BGE-M3: feasible하고 latency와 자원이 가장 작다. 그러나 모든 조건에서 `Sufficiency@K`가 Kanana보다 낮은 K가 있고, 높은 K는 없다.
- Qwen3-Embedding-0.6B: 위와 같다.
- O4 / O5: 평가하지 않았다 (§5 note). 선택에서 제외된 것이 아니라 평가 대상이 아니었다.

**confidence.** 품질 우위는 소수 item에서 나온다(주로 calendar 5 item, 1 item = 8.33pp). 따라서 confidence는 MODERATE로 유지한다(§5.1, §5.2). "품질이 실질적으로 구분되지 않는다"는 판단은 §3의 동률 기준으로 대신하며, 그 기준에 따르면 동률이 아니다.

## 6.2 Status

§3 driver rule, §4.3의 네 항목(VRAM/RAM, 질의 latency, 인덱싱 latency, 호스트 사양), §4.5 reference profile이 모두 owner decision으로 해소되었다. §8의 blocker가 모두 닫혔으므로 Status는 **`Accepted`**다.

## 6.3 Accepted의 의미와 범위

Accepted는 **"현재 evidence와 constraint 아래에서 embedding 선택이 확정되었다"**는 뜻이다.

- 적용 범위: Golden v1(evaluable 12 item) / pilot-v0.1 corpus(7 문서, 159 chunk) / P0 · C0 · S0 dense baseline / §4.5 reference profile(RTX 4090 24 GiB, 128 GiB class, single node, **CUDA**, warm, single request).
- evidence:
  - quality: Stage 2(§5.1)와 Stage 3(§5.2). 모든 run이 clean tree에서 실행되었고 Run Manifest 15개로 기록되어 있다.
  - operational: §4.4의 `retrieval-latency-v0.2` **CUDA artifact 3개**(Kanana / BGE-M3 / Qwen3). dirty tree에서 측정했으며, `009b592b` + dirty patch로 측정 source가 byte-identical하게 재현된다. Run Manifest Spec §9.1은 patch를 기록한 dirty run을 허용한다. CPU artifact(Kanana / BGE-M3)는 informational이다. Qwen3 / CPU는 INCOMPLETE(host kernel fault)이며, 판정에 쓰는 evidence가 아니므로 Accepted에 영향이 없다.
  - 두 evidence는 서로 다른 측정이다.
- 증명하지 **않은** 것: CPU-only 배포, 동시 부하(concurrent load, NFR-P03), production traffic, reference profile 밖의 hardware, Phase 3 LLM co-location(T8), RAG 전체 또는 generation latency, O4/O5를 포함한 다른 후보보다의 우위, 다른 corpus나 domain으로의 일반화.
- confidence: MODERATE (§5.1, §5.2).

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
- Stage 2/3 품질 evidence와 §4.4 운영 관측은 RTX 4090 host에서 측정했다. D2(로컬 실행 가능성)와 D4(자원 요구량)는 §4.5 reference profile 기준 feasibility로 평가했다. 다른 hardware, CPU-only 배포, Phase 3 co-location에서의 feasibility는 평가하지 않았다 (§9 T7, T8).
- Kanana는 세 후보 중 latency와 자원이 가장 크다: GPU warm retrieval p95가 BGE-M3의 약 4배이고, GPU process 사용량은 약 3.3배다. 품질 우선 rule에서 치르는 비용이다.
- Limitations: 7문서 / 159 chunk / 12 query의 pilot 규모다. single request 측정이며 동시성과 부하는 측정하지 않았다(NFR-P03). 실제 사용자 traffic도 아니다. 측정값은 한 종류의 hardware에 한정된다. 운영 latency 측정은 dirty tree에서 실행했으며, `009b592b`에 patch를 적용하면 측정 source와 byte-identical하게 재현된다(§4.4 Artifacts).
- 한계: 차이 대부분이 calendar 5 item에서 발생했고, non-calendar item은 변별력이 낮으며, `0409`/`0618` shared chunk limitation이 남아 있다 (§5.1 Limitations, §5.2). 다른 corpus/domain으로 일반화하지 않는다.

---

# 8. Open Dependencies

이 ADR이 Accepted로 가기 위해 **먼저 닫혀야 하는 것**들. 2026-09-26 기준으로 모두 닫혔다.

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
운영 latency / resource 관측                   완료 (§4.4). 측정값이며 상한이 아님
§4.3 VRAM/RAM                                 해소 — reference profile feasibility (§4.5, owner decision)
§4.3 질의 latency 상한                         해소 — warm GPU retrieval p95 <= 100 ms (§4.5)
§4.3 호스트 사양                                해소 — §4.5 reference deployment profile
§4.3 인덱싱 latency                            해소 — 수치 상한 없음, reference profile indexing feasibility (§4.5)
§3 driver 가중치                               해소 — lexicographic + constraint rule (§3, owner decision)
```

의존 방향: `golden-dataset-spec → retrieval-benchmark-plan → ADR-001` (역참조 없음)

---

# 9. Revisit Triggers

아래 중 하나가 발생하면 이 ADR을 다시 연다.

```
T1. Phase 2 hybrid retrieval 도입 → sparse/dense 조합 요구가 embedding 선택을 바꾸는 경우
T2. Phase 3 local LLM serving 도입으로 GPU가 확보되어 §4.2 compute budget이 무효화되는 경우
    (2026-09-26 이후 decision 기준 환경은 §4.5 reference profile이다. hardware 변경은 T7, co-location은 T8을 따른다.)
T3. corpus 규모가 exact search 가정을 깨는 수준으로 증가 → §2.1 분리 근거의 전제가 무너짐.
    store 재검토는 ADR-003 소관이지만, ANN 도입이 embedding 차원/정규화 선택에 영향을 주면 이 ADR도 다시 연다
T4. Golden Dataset v2.0 (annotation/metric semantics 변경) → re-baseline 필요, 기존 점수 직접 비교 금지
T5. 선택한 provider의 모델 deprecation 또는 과금 정책 변경
T6. ADR-002의 chunking 결정이 C0에서 바뀜 → §6 근거 pair가 달라짐 (Benchmark Plan §6.4)
T7. §4.5 reference deployment profile(RTX 4090 24 GiB / 128 GiB class / single node)이 바뀜
    → feasibility와 latency target 판정을 새 hardware에서 다시 수행
T8. Local LLM + embedding GPU co-location feasibility must be re-evaluated in Phase 3.
    → §4.5 feasibility는 standalone 기준이며 co-location을 검증하지 않았다
T9. retrieval latency target(§4.5)이 바뀌거나, corpus/query 규모가 Golden v1 · pilot 규모를
    크게 넘거나, concurrency/load 요구가 정의됨 → §4.5 target의 적용 범위를 벗어남
T10. embedding 후보 집합이 바뀜 (예: O4 / O5 또는 새 후보를 Stage 1에 등록)
T11. corpus 규모의 유의미한 증가, ingestion architecture 변경, 문서 갱신 주기/SLO 정의,
     indexing throughput requirement 정의, deployment hardware 변경
     → indexing latency/throughput 기준을 새로 정의하고 이 ADR을 다시 연다
```
