# M4-5 Reranker Candidate Selection

- 상태: 후보 선정 완료 (smoke, non-canonical)
- 실행일: 2026-10-01
- 기준 revision: `7354723504b13838e8a62aaa9ae5f62f43cd73e5` (M4-4 canonical)
- 선택: **`BAAI/bge-reranker-v2-m3`** @ `953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e`
- 산출물: `evaluation/reranker-smoke/m4_5_reranker_smoke.py`, `evaluation/reranker-smoke/results/{gte,bge,qwen4b,summary}.json`
- 재실행: final review P1 수정 후 GTE만 재실행했다(2026-10-01 09:35 UTC). BGE와 Qwen은 최초 실행 artifact를 byte 그대로 재사용했다(§7.1).

이 문서는 후보 선정 기록이다. 아래 숫자는 smoke 관측값이다. Phase 2 retrieval metric이 아니며 M4-4 canonical 값과 비교하거나 인용하지 않는다. Protocol, Golden, Corpus, metric 정의, RRF, BM25, `candidate_depth`, production code는 바꾸지 않았다.

## 1. 목적

Hybrid(RRF) 후보 문서를 재정렬할 reranker를 2~3개 조사하고, smoke로 하나를 고른다. 그 모델은 M4-6 adapter 구현과 M4-7 3-way canonical benchmark(Dense / Hybrid / Hybrid+Rerank)의 입력이 된다. 이번 선정으로 Hybrid+Rerank가 최종 pipeline으로 확정되지는 않는다.

## 2. M4-4 배경

| | Suff@1 | Suff@3 | Suff@5 | MRR |
|---|---|---|---|---|
| Dense | 0.8333 | 1.0000 | 1.0000 | 0.9444 |
| Hybrid | 0.7500 | 1.0000 | 1.0000 | 0.9167 |

M4-4 판정은 `PRIMARY_REGRESSED`, `SECONDARY_REGRESSED`, `LATENCY_ACCEPTABLE`, 결론은 DENSE PREFERRED였다(`evaluation/results/p2-comparison-73547235.json`). Hybrid가 top-1을 놓친 item은 gd-003과 gd-004다. 둘 다 학사일정 개정본 사이의 버전 판별 문제다.

## 3. 후보 탐색 기준

요청의 우선순위를 그대로 적용했다. 하드 필터는 다음과 같다.

- 한국어 부적합
- RTX 4090 실행 불가
- license 불명확, 또는 비상업 조건(공립학교 시스템 운영과 충돌할 수 있음)
- 로컬 inference 경로 불명확
- model card 불충분
- max length 부족
- 유지보수 불확실

경량 / 균형 / 고성능을 하나씩 두어 구조가 서로 다르게 했다. 모든 사실값은 Hugging Face API(`/api/models/<repo>`)와 각 repo의 `README.md`·`config.json` 원문에서 가져왔다(2026-10-01 조회). 확인하지 못한 값은 UNKNOWN으로 적었다.

## 4. 후보 목록

| | A. 경량 | B. 균형 | C. 고성능 |
|---|---|---|---|
| 모델 | `Alibaba-NLP/gte-multilingual-reranker-base` | `BAAI/bge-reranker-v2-m3` | `Qwen/Qwen3-Reranker-4B` |
| 제공 | Alibaba-NLP (Tongyi) | BAAI | Qwen (Alibaba) |
| Revision | `8215cf04…8831c` | `953dc6f6…d41e` | `22e68366…bcfeede5` |
| HF | https://huggingface.co/Alibaba-NLP/gte-multilingual-reranker-base | https://huggingface.co/BAAI/bge-reranker-v2-m3 | https://huggingface.co/Qwen/Qwen3-Reranker-4B |
| 공식 문서 | card + mGTE paper (arXiv 2407.19669) | card + https://github.com/FlagOpen/FlagEmbedding | card + https://github.com/QwenLM/Qwen3-Embedding, https://qwenlm.github.io/blog/qwen3-embedding/ |
| 구조 | encoder cross-encoder, `NewForSequenceClassification` (custom code, `trust_remote_code`) | encoder cross-encoder, `XLMRobertaForSequenceClassification` (24 layers, hidden 1024) | decoder LLM `Qwen3ForCausalLM`. 마지막 token의 `yes`/`no` logit으로 P(yes)를 계산한다. 분류 head는 없다 |

### 후보별 조사 항목

**A. gte-multilingual-reranker-base**
- Korean: card `language` 목록에 `ko`가 있다. 70+ languages.
- Params: 305,959,681 (safetensors F16).
- Max input: 8192 tokens (card 명시, config `max_position_embeddings` 8192).
- 입력: `tokenizer([query, passage])` pair. score는 `logits.view(-1)`의 raw logit으로, 높을수록 관련이 크다. card는 0~1 해석을 제공하지 않는다.
- Batch: 가능(card 예제가 pair list).
- License: apache-2.0.
- 유지보수: card 최종 수정 2025-07-05. modeling code는 별도 repo `Alibaba-NLP/new-impl`에 있다(최종 수정 2024-08-11).
- 알려진 제약: `auto_map`이 `new-impl`을 revision 없이 참조한다. 따라서 `code_revision`을 주지 않으면 Transformers 4.57.6은 `main`으로 resolve한다. model `revision`과 별도로 code revision을 pin해야 한다. 이번 smoke는 loader에 `code_revision=40ced75c3017eb27626c9d4ea981bde21a2662f4`를 전달했고, 로드된 code를 검증했다(§7.1). card는 가속에 xformers/unpadding을 권장하지만 이번 smoke에는 설치하지 않았다.
- 구현 복잡도: 중간. remote code 신뢰와 pin이 필요하다.

**B. bge-reranker-v2-m3**
- Korean: card의 `language`는 `multilingual`뿐이고 한국어가 명시되어 있지 않다. 한국어 지원은 이번 smoke 실측으로만 확인했다(§12).
- Params: 567,755,777 (safetensors F32 저장).
- Max input: config `max_position_embeddings` 8194(XLM-R의 offset 2를 빼면 8192 위치). card 예제는 `max_length=512`를 쓰지만 이는 모델 한계가 아니다. 공식 한계는 card에 직접 명시되어 있지 않다(UNKNOWN). 본 corpus의 pair는 최대 448 tokens였다.
- 입력: `[query, passage]` pair. score는 raw logit이다. card에 따르면 sigmoid로 0~1에 매핑할 수 있다.
- Batch: 가능.
- License: apache-2.0.
- 유지보수: HF repo 최종 수정 2024-06-24. 공식 GitHub FlagEmbedding은 2026-08-24에 push되었고 archived가 아니다.
- 알려진 제약: card는 fp16이 "slight performance degradation"을 준다고 적는다.
- 구현 복잡도: 낮다. 표준 `AutoModelForSequenceClassification`이며 custom code가 없다.

**C. Qwen3-Reranker-4B**
- Korean: card는 "100+ Languages"라고만 적고 한국어를 개별 명시하지 않는다(UNKNOWN). smoke 실측으로 동작은 확인했다.
- Params: 4,021,784,576 (BF16).
- Max input: 32k context (card). config `max_position_embeddings`는 40960이다.
- 입력: chat prefix + `<Instruct>: {instruction}\n<Query>: {q}\n<Document>: {d}` + suffix, left padding. card는 영어 instruction을 권장한다. score는 P(yes)이며 0~1이다.
- Batch: 가능.
- License: apache-2.0.
- 유지보수: HF repo 최종 수정 2026-04-16. 공식 GitHub는 2025-09-30에 push되었다.
- 알려진 제약: `transformers>=4.51` 필요. card는 flash_attention_2를 권장하지만 이번 smoke에는 미설치였다. instruction에 따라 결과가 1~5% 달라진다고 card가 적는다. 이것은 튜닝 축이 하나 더 생긴다는 뜻이다.
- 구현 복잡도: 높다. prompt template, yes/no token id, left padding을 다뤄야 한다.

참고(제공자 자체 보고 수치, 독립 검증 아님): Qwen3-Reranker card의 MMTEB-R은 gte-multilingual-reranker-base 59.44, BGE-reranker-v2-m3 58.36, Qwen3-Reranker-4B 72.74다. 제공자가 Qwen3-Embedding-0.6B top-100 위에서 직접 실행한 값이다. 선정 근거로 쓰지 않았다.

## 5. 제외 후보

| 모델 | 제외 이유 |
|---|---|
| `jinaai/jina-reranker-v2-base-multilingual`, `jina-reranker-v3`, `jina-reranker-v3.5` | license cc-by-nc-4.0(비상업) |
| `naver/xprovence-reranker-bgem3-v2` | cc-by-nc-nd-4.0. 게다가 reranker가 아니라 context pruning 겸용이다 |
| `BAAI/bge-reranker-v2.5-gemma2-lightweight` | Gemma license(apache 아님). 9.24B F32 |
| `dragonkue/bge-reranker-v2-m3-ko` | 한국어 특화 fine-tune(apache-2.0)이지만 B와 구조가 같은 파생 모델이다. card에 학습 데이터와 절차가 없고 개인 유지보수다(최종 수정 2025-04-03). 후보 슬롯을 B의 변형에 쓰지 않았다. B 채택 후의 후속 후보로는 남겨 둔다 |
| `Dongjin-kr/ko-reranker`, `sigridjineth/ko-reranker-v1.1`, `upskyy/ko-reranker*` | 개인 공개 모델이다. 다운로드·유지보수 신호가 약하다(`sigridjineth` 45 downloads) |
| `Qwen/Qwen3-Reranker-0.6B`, `-8B` | 같은 계열 중 C(4B)를 대표로 골랐다. 8B는 BF16만으로 약 16 GB여서 Kanana embedding(M4-4 peak 8.6 GB)과 공존하기 어렵다 |
| `mixedbread-ai/mxbai-rerank-*-v2` | apache-2.0이고 Qwen2 기반 LLM reranker라 C와 구조가 겹친다. 다운로드 신호도 C보다 약하다 |
| `zeroentropy/zerank-2-reranker`, `Alibaba-NLP/gte-reranker-modernbert-base`, `cross-encoder/ettin-reranker-*` | card `language`가 영어뿐이다 |

## 6. 비교표

| 항목 | A. gte-multilingual-reranker-base | B. bge-reranker-v2-m3 | C. Qwen3-Reranker-4B |
|---|---|---|---|
| Korean | card에 `ko` 명시. smoke 이상 있음(§12) | card 명시 없음. smoke 정상 | card 명시 없음(100+). smoke 정상 |
| Multilingual | 70+ | multilingual | 100+ |
| Structure | encoder cross-encoder (custom code) | encoder cross-encoder (XLM-R) | LLM yes/no pointwise |
| Params | 306M | 568M | 4.02B |
| Max length | 8192 | 8192 위치(config), card 미명시 | 32k |
| RTX 4090 | 가능 | 가능 | 가능(VRAM 10.6 GB) |
| Load 후 VRAM | 0.64 GB | 1.14 GB | 8.10 GB |
| Peak VRAM (inference) | 0.75 GB | 1.22 GB | 10.60 GB |
| p50 / query (7 pairs) | 9.3 ms | 17.2 ms | 407.6 ms |
| p95 / query (7 pairs) | 13.4 ms | 19.7 ms | 425.7 ms |
| Load time (cache) | 1.15 s | 1.02 s | 1.98 s |
| Top1 sanity (9) | 4 | 6 | 6 |
| Top3 sanity (Suff@3, 9) | 6 | 9 | 9 |
| Off-topic top1 | 1 (gd-007) | 0 | 0 |
| License | apache-2.0 | apache-2.0 | apache-2.0 |
| HF / docs | card + paper | card + GitHub | card + GitHub + blog |
| Maintenance | card 2025-07, code repo 2024-08 | HF 2024-06, GitHub 2026-08 | HF 2026-04, GitHub 2025-09 |
| Complexity | 중간 (remote code pin) | 낮음 | 높음 (prompt/token/padding) |

## 7. Smoke benchmark 환경

- GPU: NVIDIA GeForce RTX 4090 24 GB, driver 595.91.07. 시작 시 다른 GPU compute process 없음(결과 JSON에 기록).
- CPU / RAM: i9-13900K / 128 GB.
- Python 3.12.14 (`.venv`), torch 2.14.0+cu130 (CUDA 13.0), transformers 4.57.6.
- dtype: fp16, 세 후보 공통. 세 model card 예제가 모두 fp16을 쓴다. quantization은 없다.
- Attention: transformers 기본값. flash-attn·xformers 미설치(세 후보 동일 조건).
- Batch: query당 1 batch(7 pairs). production `RerankerPort.score(query, passages)` 호출 형태와 같다.
- Warmup 3 pass, 측정 10 pass. pass마다 9 query이므로 후보당 90 sample.
- Timing: `torch.cuda.synchronize()` 전후로 `time.perf_counter_ns()`를 잰다. tokenize와 forward를 포함한다. percentile은 protocol과 같은 nearest-rank 방식이다.
- VRAM: load 직후 `memory_allocated`. 측정 전 `reset_peak_memory_stats()` 후 `max_memory_allocated`.
- 격리: 후보마다 별도 process에서 순차 실행. HF offline 모드, revision pin.
- `max_length` 2048 공통. 실행 시 truncation 0건을 assert했다(최대 pair 길이는 gte/bge 448, Qwen 779 tokens).
- 위 GPU driver, CPU, RAM 값은 GTE 재실행 artifact(`provenance.host`)에 기록되어 있다. BGE/Qwen artifact에는 이 값이 기록되지 않았다(§7.1).

### 7.1 Provenance와 GTE 재실행

Final review(P1)에서 문제가 하나 나왔다. GTE의 external code revision이 config에는 적혀 있었지만, 실제 loader 호출에는 전달되지 않았다. 최초 실행 당시 cache에 우연히 같은 revision이 있었으므로 기존 결과가 틀렸다는 증거는 없었다. 하지만 같은 script를 다시 실행하면 `new-impl`의 `main`이 바뀔 때 결과가 달라질 수 있었다. 수정 내용은 다음과 같다.

| 항목 | 값 |
|---|---|
| Model repo / revision | `Alibaba-NLP/gte-multilingual-reranker-base` @ `8215cf04918ba6f7b6a62bb44238ce2953d8831c` |
| External code repo | `Alibaba-NLP/new-impl` (`auto_map`의 `Alibaba-NLP/new-impl--modeling.*`, `--configuration.NewConfig`) |
| Pinned code revision | `40ced75c3017eb27626c9d4ea981bde21a2662f4` |
| 실제 loader 호출 | `AutoModelForSequenceClassification.from_pretrained(repo, revision=<model revision>, code_revision=<pinned>, local_files_only=True, trust_remote_code=True, torch_dtype=float16)`. tokenizer는 built-in `XLMRobertaTokenizerFast`이며 remote code를 쓰지 않는다(검증함) |
| Pinned source | `configuration.py` git blob `8f8b2bd7…`, sha256 `34110880…4fe4`. `modeling.py` git blob `5470302b…`, sha256 `374670b4…50a0`. blob id는 Hub API의 해당 commit tree 값과 일치함을 확인했다 |
| Loaded identity 검증 | load 직후 model/config class가 `transformers_modules.Alibaba_hyphen_NLP.new_hyphen_impl.40ced75c….{modeling,configuration}`에서 import됐는지 확인한다. 실제로 import된 source file의 git blob sha1과 sha256이 pin과 같은지 확인한다. 다른 commit의 module이 import됐는지와 `auto_map` repo도 확인한다. 하나라도 어긋나면 artifact를 쓰지 않고 중단한다(fail-closed). 결과는 `gte.json`의 `load.remote_code_identity`(`verified: true`)에 있다 |
| Artifact integrity | `--summarize`는 artifact마다 다음을 다시 검사하고, 불일치가 있으면 summary를 쓰지 않는다: 입력 hash(Golden, C0, Hybrid/Dense 결과, candidate pool), benchmark 조건, candidate spec, remote-code identity, script sha256 |

GTE 재실행 artifact의 실행 provenance(`provenance`):
- script `evaluation/reranker-smoke/m4_5_reranker_smoke.py`, sha256 `e69c37c36e33ae0405c360afe08bdddd63c01d1007fe294b3b1d9f593533fa3f`. untracked이므로 script identity는 이 sha256이다.
- git HEAD `7354723504b13838e8a62aaa9ae5f62f43cd73e5`, branch `eval/m4-5-reranker-selection`, working tree dirty(status 목록 기록).
- 실행 시각 2026-10-01T09:35:48Z. host i9-13900K, 32 logical CPU, RAM 131,635,316 kB, RTX 4090 driver 595.91.07, HF offline.
- 로드된 parameter dtype: `torch.float16` 305,959,681개(전부).

재실행 조건은 최초 실행과 같다: 같은 9 query, 같은 canonical Hybrid top-7 pool(sha256 `1eb01061…`), 같은 representative passage와 입력 hash, CUDA RTX 4090, fp16, query당 7 pairs 1 batch, warmup 3, measured 10, 같은 scoring 로직. 결과는 다음과 같다.

| GTE | 최초 실행 | 재실행 |
|---|---:|---:|
| Ranking (9 item) | — | 동일 |
| Raw score (63개) | — | bit 단위 동일(최대 차이 0.0) |
| Top1 relevant | 4 | 4 |
| Suff@3 | 6 | 6 |
| Off-topic top1 | 1 (gd-007) | 1 (gd-007) |
| p50 | 9.21 ms | 9.28 ms |
| p95 | 13.59 ms | 13.41 ms |
| Load 후 VRAM | 635,546,112 B | 635,546,112 B |
| Peak VRAM | 746,080,256 B | 746,080,256 B |

ranking과 sanity가 같으므로 A의 탈락 근거(§15)는 그대로 성립한다. latency 차이는 실행 간 변동 범위다.

BGE와 Qwen은 재실행하지 않았다. 두 artifact는 최초 실행 byte 그대로이며, 현재 integrity 검사(입력 hash, 조건, spec)를 통과한다. 두 artifact는 P2 provenance 보강 이전 schema(`m4-5-reranker-smoke-v1`)여서 다음 값을 기록하지 않았다: script sha256, git 상태, 실행 시각, host, loaded dtype. summary는 이 값들을 `NOT_RECORDED`로 표시하며, 현재 값으로 채워 넣지 않았다. 추론: 최초 script(sha256 `1d469fd5…`)의 mtime이 두 artifact 생성 시각보다 앞서므로 그 script로 실행된 것으로 보이지만, artifact에 기록된 사실은 아니다. 수정된 script는 BGE/Qwen의 loader 인자와 scoring 경로를 바꾸지 않는다(`code_revision`은 remote-code 후보에만 추가된다).

## 8. Smoke benchmark 입력

모델 실행 전에 Golden v1의 evaluable item 12개 중 9개를 고정했다(script의 `SMOKE_ITEMS`). 이후 바꾸지 않았다.

| Item | Slice |
|---|---|
| gd-001 | superseded, 최신 개정본, hard negative |
| gd-002 | temporal 비교, multi-evidence (한 group에 2문서) |
| gd-003 | superseded 최초본, Hybrid top-1 miss |
| gd-004 | superseded 중간본, Hybrid top-1 miss |
| gd-005 | alternative evidence groups (학사일정 ↔ 전형요강) |
| gd-007 | 표(TABLE), easy |
| gd-009 | terminology mismatch ("진행 상태" ↔ "마무리되었습니다"), prose |
| gd-012 | list, easy |
| gd-015 | 표, hard negative (방과후) |

제외한 3개(gd-006, gd-008, gd-013)는 같은 문서·유형의 easy item으로, 다른 item과 겹친다. 질의 문자열은 canonical run의 `queries[*].sha256`과 일치함을 검증했다. Golden과 C0 payload의 sha256도 canonical Hybrid run의 입력과 일치함을 확인했다.

## 9. Candidate pool

- 출처: canonical Hybrid 결과 `computation.rankings` (`p2-hybrid-kanana-c0-73547235.json`, read-only).
- N = 7 = Hybrid `k_max`. pilot-v0.1에는 문서가 7개뿐이어서 pool은 query마다 corpus 전체다. 실제 `candidate_depth` 20도 7개를 넘지 못한다.
- Passage: 문서별 대표 chunk(`chunk_id`)의 C0 `raw_text`. §22.1 "RerankerPort.score(query, 대표 passages)"와 같은 단위다.
- 세 후보 모두 같은 pairs를 같은 입력 순서로 받는다. pool sha256은 `1eb01061c3526edc3885949d15fe66c3d770fe9d9361cbe3062e0317106aaa1f`다.
- 재정렬: score 내림차순. 정확히 같은 score면 Hybrid 순서를 유지한다(`test_the_reranker_reorders_and_an_exact_tie_keeps_the_fused_order`와 같은 규칙).

## 10. 후보별 결과

세 후보 모두 load와 inference에 성공했고 batch inference가 동작했다. 10 pass 동안 score drift는 0.0이었고 ranking도 변하지 않았다.

첫 관련 문서의 rank는 다음과 같다(1이 top-1).

| Item | Hybrid (rerank 없음) | Dense | A. gte | B. bge | C. Qwen-4B |
|---|---|---|---|---|---|
| gd-001 | 1 | 1 | 2 | 2 | 2 |
| gd-002 | 1 | 1 | 2 | 2 | 2 |
| gd-003 | 2 | 1 | 4 | **1** | 3 |
| gd-004 | 2 | 3 | 4 | 3 | **1** |
| gd-005 | 1 | 1 | 1 | 1 | 1 |
| gd-007 | 1 | 1 | **5** | 1 | 1 |
| gd-009 | 1 | 1 | 1 | 1 | 1 |
| gd-012 | 1 | 1 | 1 | 1 | 1 |
| gd-015 | 1 | 1 | 1 | 1 | 1 |

| 9-item smoke 집계 | Hybrid | Dense | A | B | C |
|---|---|---|---|---|---|
| top-1이 관련 문서 | 7 | 8 | 4 | 6 | 6 |
| Suff@1 predicate | 6 | 7 | 4 | 6 | 6 |
| Suff@3 predicate | 9 | 9 | 6 | 9 | 9 |
| 평균 RR | 0.889 | 0.926 | 0.633 | 0.815 | 0.815 |

sufficiency와 RR은 `scripts/stage2_metrics`의 canonical 함수를 재사용해 계산했다. 9-item subset의 smoke 관측값이므로 M4-4 수치와 비교하지 않는다.

## 11. Latency / VRAM

§6 표 참고. 참고로 M4-4 Hybrid의 warm retrieval p95는 약 18.2~18.7 ms였다. B를 붙이면 query당 p95 약 +20 ms로 같은 자릿수다. C는 약 +426 ms로 retrieval 전체보다 20배 이상 크다. C의 peak 10.6 GB에 M4-4 embedding peak 8.6 GB를 더하면 약 19 GB가 되어 24 GB 안에는 들지만 여유가 작다. B는 1.2 GB다.

## 12. Ranking sanity

**Corpus 구조에서 오는 한계(실측).** 학사일정 4개 버전의 C0 chunk에는 개정일이 전혀 나오지 않는다. 대표 chunk 전체를 검색했다. gd-003과 gd-004에서는 0409와 0618의 대표 passage가 byte-identical이어서 세 모델 모두 두 문서에 같은 score를 줬다. 현재 passage-only input contract(title, document id, version metadata 없음)에는 이 두 item에서 해당 document version을 구분할 정보가 없다. 따라서 gd-003·gd-004에서 나온 rank 차이는 모델 품질 신호로 해석하지 않는다. B가 gd-003을, C가 gd-004를 맞힌 것도 마찬가지다. 이것은 현재 input contract에 대한 관찰이며, 다른 input을 받는 reranker도 구분할 수 없다는 뜻은 아니다. gd-001·gd-002에서는 버전별 대표 passage가 서로 다르다. 그래서 이 두 item의 순위 오류를 같은 원인으로 단정하지 않는다. 세 모델 모두 두 item에서 첫 관련 문서를 2위에 두어 후보 간 차이는 없었다.

**버전 판별이 없는 5개 item(gd-005, 007, 009, 012, 015)**
- A: gd-007(교육과정 표 질문)에서 `admission-guide-2027`을 top-1으로 올리고 정답을 5위로 내렸다. obvious off-topic 실패다. 전체 score 범위도 좁다. 5개 item의 최고 score가 0.23~0.48 logit이고, 관련 문서와 최상위 비관련 문서의 margin은 −0.35~+0.88이다.
- B: 5/5 top-1. 관련 문서와 최상위 비관련 문서의 margin은 +1.0~+8.8 logit이다.
- C: 5/5 top-1. gd-007, 009, 012, 015에서 관련 P(yes)는 0.92~0.999, 비관련은 0.005 이하다. gd-005에서는 관련이 없는 학사일정 버전도 0.77~0.84를 받아 margin이 +0.002다.

**학사일정 item의 family 분리.** B와 C는 4개 item 모두에서 학사일정 계열 4문서를 비학사일정 3문서보다 위에 뒀다. A는 gd-003에서 `admission-guide-2027`(-0.130)을 정답 0223(-0.247)보다 위에 뒀다.

**Hard negative.** gd-001에서는 세 모델 모두 hard negative(0312 또는 0409)를 정답 0618보다 위에 뒀다. passage가 서로 다른 item이며, 원인은 확인하지 않았다. gd-003에서는 A와 C가 hard negative 0618을 위에 뒀다. 이 item은 0409와 0618의 passage가 byte-identical이어서, 현재 input에는 구분 정보가 없다.

**Score saturation.** gd-001에서 C는 target 0618과 hard-negative 0409·0312에 P(yes)를 각각 약 0.9902 / 0.9912 / 0.9902로 줬다. 세 값이 약 0.99에 몰려 score separation이 거의 없었고, margin은 -0.001이다. 이 관찰은 gd-001에 한정된다. 예를 들어 gd-003에서 같은 버전들의 P(yes)는 0.03~0.25로 포화되지 않았다.

## 13. Known limitations

- Smoke다. 9 item, 7 문서, 1회 실행이다. 통계적 결론이 아니며 canonical metric도 아니다.
- Pilot corpus가 작아 pool이 corpus 전체다. depth·fusion과 상호작용하는 효과는 관찰할 수 없다.
- 이번 smoke에서 **어떤 reranker도 Hybrid 순서를 개선하지 못했다.** top-1 기준으로 B와 C는 Hybrid 7에서 6으로, A는 4로 내려갔다. 손실은 모두 passage에 버전 정보가 없는 학사일정 item에서 나왔다. 따라서 M4-7에서 Hybrid+Rerank가 Dense를 넘을 것이라는 기대는 이 근거로 세울 수 없다.
- A·C의 권장 가속(xformers, flash-attn)은 미설치였다. C의 latency는 이 조건의 값이다. flash-attn을 써도 B와의 자릿수 차이가 뒤집힐지는 UNKNOWN이다.
- B의 공식 한국어 성능 수치와 card상 max input 명시는 확인하지 못했다(UNKNOWN).
- 실행 시점 working tree: HEAD는 `7354723`이고, M4-4 산출물과 smoke script가 untracked 상태였다. canonical 실행 조건(clean tree)이 아니다. GTE 재실행 때는 M4-5와 무관한 `src/dask/api/errors.py` 수정도 working tree에 있었다(artifact의 status에 기록됨). smoke script는 이 파일을 import하지 않는다.
- BGE/Qwen artifact에는 실행 provenance(script sha256, git 상태, 시각, host, dtype)가 없다(§7.1).

## 14. 최종 선택

**`BAAI/bge-reranker-v2-m3`**, revision `953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e`, fp16, `[query, passage]` pair, raw logit score.

## 15. 선택 근거

요청한 판단 순서를 그대로 적용했고, 가중합은 쓰지 않았다.

1. **한국어 ranking sanity**: A는 버전 판별과 무관한 교육과정 질문(gd-007)에서 off-topic 문서를 top-1으로 올렸다. family 분리도 깨졌다(gd-003). code revision을 pin해 재실행한 결과도 ranking과 score가 같았다(§7.1). A를 제외했다.
2. **RTX 4090 가능성**: B와 C 모두 가능하다.
3. **License·유지보수**: B와 C 모두 apache-2.0이고 공식 GitHub이 유지되고 있다.
4. **품질**: B와 C는 9-item 집계가 같다(top-1 6, Suff@3 9, RR 0.815). 버전 판별이 없는 5 item에서도 둘 다 5/5다. 차이가 나는 item은 corpus에 버전 정보가 없는 곳뿐이다. 품질 차이는 관찰되지 않았다.
5. **품질이 비슷하면 운영성**: B는 p50 17.2 ms 대 407.6 ms로 약 24배(23.7배) 빠르다. peak VRAM은 1.22 GB 대 10.60 GB(약 1/8.7)다. 표준 `AutoModelForSequenceClassification` 경로를 쓰고, custom code나 prompt·instruction 튜닝 축이 없다. gd-001에서 C에 나타난 P(yes) 몰림(§12)도 raw logit을 쓰는 B에서는 나타나지 않았다. B를 선택했다.

> 이 Reranker를 선택한 이유는, 한국어 smoke에서 off-topic 실패 없이 비교 후보 중 최고 수준의 ranking sanity(Qwen3-4B와 smoke summary 기준 동률)를 보였고, 그 품질을 Qwen3-4B보다 약 24배 낮은 latency와 약 1/9 peak VRAM으로, 표준 cross-encoder 경로에서 제공했기 때문이다.

### Why not others

- **A. gte-multilingual-reranker-base**: 가장 빠르고 가볍다. 하지만 버전 판별과 무관한 교육과정 질문에서 off-topic 문서를 top-1으로 올렸고 score 분리 폭도 좁다. 한국어 sanity 기준에서 탈락했다. pin을 적용해 재실행해도 결과가 같았다. 외부 remote code를 `code_revision`으로 따로 pin하고 검증해야 하는 운영 부담도 있다.
- **C. Qwen3-Reranker-4B**: 품질은 B와 동률이고 비학사일정 item에서 score 분리는 가장 깔끔했다. 하지만 이번 데이터에서 그 품질을 얻는 데 B보다 약 24배 긴 latency와 약 9배의 VRAM이 든다. prompt template과 instruction이라는 추가 변수도 생긴다. 품질 차이가 관찰되지 않았으므로 운영성에서 졌다.

## 16. 다음 단계

M4-6: 선택한 reranker의 adapter 구현 → `HYBRID_RERANK` path 연결(현재 모든 entry point에서 기동 거부) → unit/integration test → M4-7 Dense vs Hybrid vs Hybrid+Rerank canonical benchmark.

M4-6/M4-7에서 결정할 사항이며, 이번 단계에서는 바꾸지 않았다.

- reranker model/revision을 canonical에 기록할 위치. §22.1 미결정 항목이고 protocol·run manifest가 소유한다.
- 3-way protocol의 latency 판정에 reranker 시간을 포함하는 방식.
- 학사일정 버전 판별 문제는 passage text에 버전 정보가 없어서 생긴다. reranker 선택으로 해결되지 않는다. 대응(예: 문서 metadata를 passage에 붙이기)은 C0·대표 passage 계약을 바꾸는 일이라 이번 범위 밖이며 별도 결정이 필요하다. 이 smoke 결과를 보고 benchmark 조건을 바꾸지 않았다.
