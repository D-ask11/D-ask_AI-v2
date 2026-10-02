# M4-6 Reranker Integration

- 상태: 구현·테스트 완료, final review P1-01 수정 반영(§10), 리뷰 대기 (uncommitted)
- 작성일: 2026-10-01
- 기준 revision: `76febb76a8b2d2e6fffe26928f1a75bb8f3c92f4` (origin/main, M4-4 PR #43 merge), branch `feat/m4-6-reranker-integration`
- 대상: M4-5가 고른 `BAAI/bge-reranker-v2-m3` @ `953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e`

이 문서는 통합 기록이다. **성능 평가가 아니다.** 여기서 증명하는 것은 하나뿐이다. 선택한 reranker가 기존 architecture 계약을 깨지 않고 production retrieval pipeline에 연결되어 동작한다. Dense / Hybrid / Hybrid+Rerank의 final benchmark와 measured conclusion은 M4-7이 소유하고, production pipeline adoption decision은 M4-8 / ADR-004가 소유한다. 아래 smoke 숫자는 계약 확인용이며 품질 신호가 아니다.

## 1. 소유 문서

| 무엇 | 어디 |
|---|---|
| 계약 (port는 score만, 정렬·tie-break·truncation은 AI, 최종 stage score) | System-Architecture §22.1 (M4-6 행 추가) |
| 구현 선택 (model/revision, device/dtype, sequence budget, 설정, 실패 경계) | `docs/m2-service-baseline.md` §2.15 |
| 모델 선정 근거 | `docs/evaluation/m4-5-reranker-candidate-selection.md` (변경 없음) |

이 문서는 위 내용을 다시 정의하지 않는다. 검증 결과와 보존 확인만 기록한다.

## 2. 구현 요약

```
query → embed → HybridReadPort (dense ∥ BM25, depth 20) → RRF → DocumentCandidate (fused 순서)
      → RerankerPort.score(query, 대표 passages)          ← TransformersBgeReranker (신규)
      → RetrievalService: (-score, fused 위치) 정렬     ← 기존 M4-1 코드, 변경 없음
      → top_k → evidence_id (최종 rank) → RetrievalResult(strategy=HYBRID_RERANK)
```

- `RetrievalService`는 바꾸지 않았다. 개수·유한성 검사, `(-score, index)` 정렬, reranker score를 `retrieval_score`로 쓰는 것은 M4-1부터 있던 코드다.
- 신규 adapter: `src/dask/infrastructure/reranking/transformers_bge.py`. M4-5 smoke script를 import하지 않는다.
- Composition Root: `HYBRID_RERANK`일 때만 `build_reranker()`가 adapter를 load한다(embedding보다 먼저). 기동 거부 placeholder를 제거했다. 다른 mode에 reranker를 주입하면 거부한다.
- 설정 2개 추가: `DASK_RERANKER_CACHE_DIR`, `DASK_RERANKER_LOCAL_FILES_ONLY`. model·revision·device·dtype는 설정이 아니다.

## 3. 결정과 근거

| 항목 | 결정 | 근거 |
|---|---|---|
| Revision | full SHA 상수 | floating revision 금지. embedding `frozen_candidate`와 같은 방식 |
| Load | `snapshot_download(revision)` → 경로 이름 = revision 확인 → 경로에서 load | embedding adapter와 같다. 다른 revision이 쓰이는 경로가 없다 |
| `trust_remote_code` | `False` (tokenizer, model 모두) | 표준 `XLMRobertaForSequenceClassification`이며 필요 없다 |
| Device | CUDA 고정, CPU fallback 없음 | M4-5는 CUDA fp16만 측정했다. CUDA가 없으면 기동 실패. embedding의 "no automatic fallback"과 같다 |
| dtype | `dtype=torch.float16` 명시, load 후 전 parameter 확인 | checkpoint가 float32로 저장되어 있어 자동 추론하면 조건이 바뀐다. 4.57.6에서 `torch_dtype`가 아니라 `dtype`를 쓴다(embedding adapter와 같다) |
| Score | raw logit, Python float | M4-5와 같다. sigmoid·정규화 없음 |
| Input | `[query, 대표 passage]`만 | M4-7 비교 조건. title·date·metadata를 넣어 gd-003/004 한계를 몰래 고치지 않는다 |
| Max length | pair 2048, truncation 없음, tensor 생성 전 preflight, 초과 → 실패 | M4-5 cap. §4, §10 참고 |
| Public query 상한 | 1000 code points, API schema에서 400 (모든 mode) | api-specification §4.3 (owner 결정 2026-10-01). 2048과 별개 계약 |
| Batch | call당 1 batch, padding=longest | M4-5와 같다. batch-size 설정은 추가하지 않았다 |
| 빈 passages | `()` 반환, tokenizer·model 호출 없음 | service도 빈 후보에는 호출하지 않는다 |
| 빈 query / passage | `SystemFailure` | owner(`AIInput`, `RetrievalCandidate`)가 이미 non-blank를 보장한다. adapter에 오면 계약 위반이다 |
| 동시성 | instance lock 안에서 tokenize + forward | chat route가 thread pool에서 실행된다. fast tokenizer의 padding 설정은 공유 객체이고 GPU는 한 번에 하나다 |
| 실패 | 전부 `SystemFailure(EXTERNAL_PROVIDER)`, type 이름만 | embedding adapter와 같은 taxonomy. 새 예외 계층 없음 |

`HYBRID_RERANK`의 `retrieval_score`는 새로 정한 것이 아니다. service 계약("최종 순서를 만든 stage의 score", M4-1 docstring·§22.1 M4-3 행)을 그대로 따른다. RRF와 합산하거나 정규화하지 않는다.

## 4. Sequence budget 근거

- M4-5는 `max_length=2048`, `truncation=True`로 실행했고 잘린 pair 0건을 assert했다(최대 448 tokens).
- 2048을 hard budget으로 쓰면 M4-5가 본 모든 입력의 encoding이 같고, evidence에 없는 잘린 text를 채점하지 않는다.
- snapshot tokenizer 측정(2026-10-01): pilot C0 159 chunk 최대 406 tokens. 800자 adversarial 문자열(공백 반복, 숫자, 문장부호, 희귀 CJK, 무작위 혼합, emoji)은 402~802 tokens였다. pair overhead는 4 tokens다. NFKC가 늘리는 문자는 글자당 1 token을 넘을 수 있으며, 같은 검사로 걸린다.
- 수정 전에는 query 길이 제한이 없었고, 초과를 padded tensor를 만든 뒤에야 검사했다. 이것이 final review P1-01이며 §10에서 수정했다.

## 5. 테스트

| 파일 | 내용 |
|---|---|
| `tests_app/test_reranker_adapter.py` (신규, 38 — P1-01 후) | pin 상수(full SHA), load 인자(revision, `trust_remote_code=False`, `dtype=float16`, local path, `.to("cuda")`), CUDA 없음·snapshot 없음·다른 revision·identity 불일치 거부, pair 형성과 1 batch, 입력 무가공, aligned Python float, 빈 passages, 빈 query/passage, 2048 경계(2048 통과, 2049 거부·model 미호출. P1-01 후 preflight 테스트로 교체, §10), NaN/±inf, shape 불일치 5종, eval + inference_mode, library 메시지 비노출(`from None`), 동시 호출 직렬화 |
| `tests_app/test_reranker_integration.py` (신규, 24) | mode isolation(DENSE 0/0, HYBRID 0/0, HYBRID_RERANK 1/1 생성·호출), HYBRID 순서 → rerank 순서, cache 설정 전달·env 읽기, 다른 mode 주입 거부, 실제 loader로 빈 offline cache → 기동 실패(embedding load 전), `create_app` 단독은 reranker 미load, A B C × (0.1, 0.9, 0.5) → B C A(identity·passage·score 정렬·evidence_id), top_k = rerank 후 prefix, 동률 A=B=1.0 → A B C, fused 순서 C A B 전부 동률 → C A B(사전순 아님), score 개수 2/4/0개 → 실패, NaN/±inf → 실패, reranker 예외 전파 |
| `tests_app/test_query_limit.py` (신규, 13 — P1-01) | public query 상한 1000 code points. §10 참고 |
| `tests_app/test_reranker_smoke.py` (신규, gated) | `DASK_SMOKE_RERANKER=1`. 실제 pinned model을 production factory로 load. 결과는 §6 |
| 기존 테스트 변경 | 기동 거부를 기대하던 4개를 삭제하지 않고 새 계약으로 바꿨다: `test_retrieval_extension`(mode가 reranker와 함께 조립되거나 build 실패로 기동 실패. 불가능한 mode는 validation 우회로 계속 거부 확인), `test_hybrid_runtime`(모든 entry point에서 reranker 없이 HYBRID로 실행되지 않음), `test_hybrid_bm25_publication`(세 mode 조립 가능, 그 외 거부). `test_module_boundaries`는 ML runtime 허용 module과 rerank 이름 module 목록에 adapter를 추가했다 |

실행 결과(2026-10-01, P1-01 수정 후 재실행, RTX 4090, torch 2.14.0+cu130, transformers 4.57.6):

| 실행 | 결과 |
|---|---|
| `uv run pytest` (tests_app 전체) | 1913 passed, 31 skipped, 13.8 s. `test_api_concurrency` hang 없음 |
| `.venv-stage1 … unittest discover -s tests` (M1 evaluation suite) | 439 OK (skipped 8) |
| `DASK_SMOKE_EMBEDDING=1` `test_hybrid_pilot_smoke` + `test_pilot_smoke` | 20 passed (DENSE·HYBRID 실제 model 경로 불변, P1-01 이전 실행) |
| `DASK_SMOKE_RERANKER=1` `test_reranker_smoke` | 1 passed |
| `git diff --check` | clean |

## 6. 실제 모델 확인 (contract smoke, benchmark 아님)

1. **Load + score** (`test_reranker_smoke.py`): pinned snapshot이 CUDA fp16, eval 상태로 load되었다. query 1개 × passage 3개의 raw logit은 (−11.03, 5.15, −10.98)이다. 관련 passage가 두 무관 passage보다 높고, 3개 모두 유한한 Python float다. 입력 순서를 뒤집으면 score도 그대로 뒤집힌다.
2. **M4-5 경로 동치** (scratch, 저장소에 남기지 않음): M4-5 `bge.json`의 9 item × 7 pair = 63 pair를 같은 query·대표 passage·순서로 production adapter에 넣었다. raw score는 **bit 단위 동일**했다(최대 차이 0.0). rank, sufficiency, MRR은 계산하지 않았다.
3. **End-to-end wiring** (scratch): 실제 Kanana와 BGE로 pilot-v0.1(7 문서)의 HYBRID / HYBRID_RERANK stack을 만들었다. `test_hybrid_pilot_smoke`의 query 5개에 대해 다음 불변식이 모두 성립했다: strategy, 후보 집합과 identity가 HYBRID와 같음, 순서 = reranker score desc + fused 순서 tie, `retrieval_score` = reranker score, `evidence_id` 연번, 기본 top_k = prefix. Golden query와 metric은 쓰지 않았다.
4. **Offline 실패**: 빈 cache + `local_files_only`와 빈 cache + `HF_HUB_OFFLINE=1` 모두 `SystemFailure: cannot resolve BAAI/bge-reranker-v2-m3@953dc6f6…: LocalEntryNotFoundError`였다. 다른 revision으로 대체되지 않았다.

## 7. 보존 확인

작업 전후 sha256을 비교했다(`evaluation/`, `docs/evaluation/`, `sources/` 아래 87개 파일). 이 문서 하나가 추가되었고, 변경되거나 삭제된 파일은 없다.

| 대상 | sha256 |
|---|---|
| `evaluation/results/p2-dense-kanana-c0-73547235.json` | `d9054acb…9074` 동일 |
| `evaluation/results/p2-hybrid-kanana-c0-73547235.json` | `03ee1ae5…126e` 동일 |
| `evaluation/results/p2-comparison-73547235.json` | `59ad5bc2…45bc` 동일 |
| `evaluation/manifests/run-p2-{dense,hybrid}-kanana-c0-73547235.yaml` | `c1f14fbe…`, `a9ac2411…` 동일 |
| `evaluation/reranker-smoke/` (script `e69c37c3…`, results 4개) | 동일 |
| `docs/evaluation/m4-5-reranker-candidate-selection.md` | 동일 |
| `evaluation/datasets/golden-v1.jsonl` | `99367b50…` 동일 |
| `evaluation/corpus/pilot-v0.1/manifest.jsonl` | `43a8d21a…` 동일 |
| `docs/evaluation/retrieval-benchmark-plan.md` (hash-pinned) | 동일 |

## 8. 남은 사항

- **P2 — 호환 문자 query.** 1000 code points 상한 안이어도 NFKC가 크게 늘리는 호환 문자로 채운 query는 pair 2048을 넘을 수 있다. 이 경우 tensor 생성 전에 `SystemFailure(EXTERNAL_PROVIDER)`가 되며(owner 결정), DENSE의 Kanana 한도 초과와 같은 분류다.
- **P2 — reranker 기록 위치.** M4-7 run manifest에 reranker model/revision/dtype/max_length를 어떻게 기록할지는 run-manifest-spec과 M4-7 protocol이 정한다(M4-5 §16과 같다).
- **P2 — forward timeout 없음.** embedding과 같은 제약이다(baseline §4.1).
- gd-003/gd-004의 버전 판별 한계(M4-5 §12)는 입력 계약의 성질이며, 이번에 바꾸지 않았다.

## 9. 다음 단계

M4-7: frozen protocol로 DENSE vs HYBRID vs HYBRID_RERANK canonical benchmark를 수행한다. 이 문서의 결과를 보고 M4-7 조건을 조정하지 않는다.

## 10. Final review P1-01 수정 (2026-10-01)

**문제.** adapter가 query를 모든 passage와 pair로 만들고 padded tensor batch를 생성한 **뒤에** 폭이 2048을 넘는지 검사했다. public query에는 상한이 없었다. 그래서 병적으로 긴 query는 검사 전에 candidate 수만큼 복제되어 큰 tensor를 만들었고, `HYBRID_RERANK`에서만 500이 났다. 사용자 입력 오류가 provider failure로 분류된 것이며 NFR-S01 취지와 어긋났다.

**Owner 결정 (2026-10-01).** public query 상한: 단위 code point, 값 1000, adapter pair 초과는 `SystemFailure(EXTERNAL_PROVIDER)` 유지. 두 한도는 서로 다른 계약이다.

| 층 | 한도 | 위반 시 | 소유 |
|---|---|---|---|
| API boundary | query ≤ 1000 code points | 400 `INVALID_REQUEST`. 저장·embedding·검색·rerank 없음. 모든 mode 공통 | api-specification §4.3 (`ChatRequest.query`, `QUERY_MAX_LENGTH`) |
| Adapter preflight | query+passage pair ≤ 2048 BGE tokens | tensor 생성·forward 전에 `SystemFailure(EXTERNAL_PROVIDER)` | m2-service-baseline §2.15 |

**Adapter 순서 (수정 후).**
1. query만 tokenize(`add_special_tokens=False`). 여기에 `num_special_tokens_to_add(pair=True)`를 더해 2048을 넘으면 거부한다. 긴 query가 passage마다 복제되기 전에 끝난다.
2. pair 전체를 token list로 encode한다(`padding=False`, `truncation=False`, tensor 없음). 최장 pair가 2048을 넘으면 거부한다.
3. 통과하면 수정 전과 같은 호출(`padding=True`, `truncation=False`, `return_tensors="pt"`)로 batch를 만든다. padding 폭이 2의 최장 길이와 다르면 거부한다. 그다음 forward한다.

모두 tokenizer 공식 API이며 special token 수를 추측하지 않는다. 입력 text는 바꾸지 않는다. tensor batch 호출은 수정 전과 같으므로 정상 입력의 encoding과 score 의미는 그대로다.

**검증.**
- `tests_app/test_query_limit.py` (신규, 13): 1000은 수락하고 1001은 거부한다(code point 단위, emoji 포함). blank 거부는 유지된다. HTTP 경로에서 DENSE / HYBRID / HYBRID_RERANK 모두 1000 → 200(embedding·검색 각 1회, rerank는 HYBRID_RERANK만), 1001 → 400 `INVALID_REQUEST`이며 message 저장·embedding·검색·rerank 0회다.
- `tests_app/test_reranker_adapter.py` (34 → 38): 호출 순서 `query → preflight → tensors`. pair 2048 통과. 2049 pair는 `query → preflight`에서 실패하고 tensor 호출과 model 호출이 없다. query 단독 초과는 `query` 호출만 있다(20 passage에 복제 없음). tensor 폭 불일치 거부. 입력 text 불변.
- M4-5 63 pair (정적 확인): query 최장 92 code points ≤ 1000, pair 최장 448 tokens ≤ 2048. 두 한도 모두 통과한다.
- 실제 모델 재확인: 63 pair raw score는 수정 후에도 M4-5와 bit 단위 동일(최대 차이 0.0)했고, `test_reranker_smoke` 결과도 같다(−11.03, 5.15, −10.98).

