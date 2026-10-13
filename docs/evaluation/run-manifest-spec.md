# Run Manifest Specification

# 0. Draft Status

```
Status: DRAFT (v0.3)
```

이 문서는 retrieval benchmark의 canonical execution record 계약 초안이다. 실제 P0/C0/S0, embedding 모델 또는 기술 채택을 결정하지 않는다.

v0.2 (M4-4)는 Phase 2 method comparison(`P2_METHOD_COMPARISON`, `retrieval.method = HYBRID`)을 기록하도록 확장한다. 기존 `schema_version: run-manifest-v0.1` manifest는 v0.1 규칙 그대로 검증하며 변경하지 않는다(§4.0).

v0.3 (M4-7)은 Phase 2 final retrieval comparison(`P2_FINAL_RETRIEVAL_COMPARISON`, `retrieval.method = HYBRID_RERANK`)과 reranker 기록 형식(§4.5.2)을 추가한다. v0.1·v0.2 manifest는 선언한 version의 규칙 그대로 계속 유효하며 다시 쓰지 않는다. `P2_METHOD_COMPARISON`의 의미(Dense vs Hybrid)는 바뀌지 않는다.

---

# 1. Purpose

Run Manifest는 benchmark 한 번의 입력, 실제 구성, 실행 환경, 평가 가능성, 제외 내역 및 결과 artifact 연결을 재현 가능한 형태로 기록한다.

이 문서가 답하는 질문은 다음과 같다.

```
"이 benchmark run에서 실제로 무엇을 사용했고 무엇을 평가했는가?"
"같은 입력과 구성으로 결과를 재현하거나 비교할 수 있는가?"
```

NFR-RE01(`docs/product/NFR.md` §12)의 실험 구성 기록 요구사항과 retrieval-benchmark-plan §9의 위임을 실행 가능한 field contract로 구체화한다.

---

# 2. Ownership Boundary

## 2.1 이 문서가 소유하는 것

- Run Manifest의 위치, 파일명 및 YAML 구조
- field type, required/nullable 조건 및 enum
- stage별 required field
- 실제 P0/C0/S0와 candidate embedding 구성의 기록 형식
- `benchmark_series_id`의 기록 형식
- document eligibility 및 GoldenItem exclusion의 실행 결과 기록 형식
- runtime/hardware와 result artifact 참조 형식
- Stage 1 result artifact의 최소 schema 및 deterministic serialization (§10.1)
- Run Manifest validation invariant(RM1~RM12)
- `schema_version` 별 검증 규칙과 v0.1 호환성 (§4.0)
- HYBRID run의 sparse / fusion / `candidate_depth` 기록 형식 (§4.5.1)
- HYBRID_RERANK run의 reranker 기록 형식과 method별 null 불변식 (§4.5.2). **구조만** 소유하며, 어떤 reranker / revision / dtype이 기대값인지는 소유하지 않는다

## 2.2 이 문서가 소유하지 않는 것

다음 의미나 실제 선택은 이 문서에서 정의하지 않는다.

```
GoldenItem schema / answerability / evidence semantics
corpus membership / document metadata
benchmark stage / metric / K 기본값 / evaluability 계산 규칙
benchmark_series의 의미와 동일 series 비교 규칙
특정 parser / chunking / search store / embedding 채택
P0 / C0 / S0의 실제 값
difficulty / challenge score 정의·산출 규칙 또는 실제 산출값
Stage 2/3 benchmark metric 결과 schema
ADR의 최종 기술 결정
```

Canonical owner는 각각 다음과 같다.

| 대상 | Canonical owner | Run Manifest 역할 |
|---|---|---|
| Golden ground truth | `golden-dataset-spec.md` | version/path/hash 기록 |
| Corpus membership | `corpus-manifest-spec.md` | version/path/hash 기록 |
| Stage, metric, evaluability, series 의미 | `retrieval-benchmark-plan.md` | 실제 실행값과 파생 결과 기록 |
| Phase 2 method comparison(Dense vs Hybrid)의 비교 조건·판정 규칙 | `phase2-hybrid-benchmark-protocol.md` | 실제 실행값과 파생 결과 기록 |
| Phase 2 final retrieval comparison(Dense vs Hybrid vs Hybrid+Rerank)의 비교 조건·판정 규칙·reranker 기대값 | `phase2-final-retrieval-benchmark-protocol.md` | 실제 실행값과 파생 결과 기록 |
| Difficulty/challenge 정의·산출 규칙 | `retrieval-benchmark-plan.md` | 저장하지 않음 |
| Difficulty/challenge 실제 산출값 | Benchmark Result Artifact | 저장하지 않음 |
| 기술 최종 채택 | ADR-001/002/003 | 채택과 무관한 실제 run 구성 기록 |

Run Manifest는 owner 문서의 의미를 복제하거나 재정의하지 않는다.

---

# 3. Manifest Location and Naming

Run Manifest는 다음 위치에 둔다.

```
evaluation/manifests/run-{run_id}.yaml
```

규칙:

- `run_id`는 lowercase kebab-case이며 corpus 내 document ID와 별개인 실행 식별자다.
- 파일명에서 `run-`을 제거한 값은 manifest의 `run_id`와 정확히 같아야 한다.
- 하나의 파일은 하나의 실행만 나타낸다.
- 생성 후 `run_id`를 재사용하거나 다른 실행에 재할당하지 않는다.
- 결과 파일은 `evaluation/results/` 아래에 두며 manifest와 물리적으로 분리한다.

---

# 4. Canonical Schema

## 4.0 Schema versions

| `schema_version` | 허용 `stage` | 허용 `retrieval.method` | `retrieval` 필드 |
|---|---|---|---|
| `run-manifest-v0.1` | `STAGE_1`, `STAGE_2`, `STAGE_3` | `DENSE` | `method`, `k_values`, `k_max` |
| `run-manifest-v0.2` | v0.1 stage + `P2_METHOD_COMPARISON` | `DENSE`, `HYBRID` | v0.1 필드 + `candidate_depth`, `sparse`, `fusion` (§4.5.1) |
| `run-manifest-v0.3` | v0.2 stage + `P2_FINAL_RETRIEVAL_COMPARISON` | `DENSE`, `HYBRID`, `HYBRID_RERANK` | v0.2 필드 + `reranker` (§4.5.2) |

- 검증기는 manifest가 선언한 `schema_version`의 규칙으로만 검증한다. 알 수 없는 값은 RM1 오류다.
- v0.1 manifest는 v0.2 필드를 가질 수 없고(unknown field), v0.2 manifest는 v0.2 필드를 모두 가져야 한다(DENSE는 `null`). v0.2 manifest는 `reranker` 필드와 `HYBRID_RERANK` method, `P2_FINAL_RETRIEVAL_COMPARISON` stage를 가질 수 없다. v0.3 manifest는 `reranker`를 항상 가져야 한다(`HYBRID_RERANK`만 non-null).
- 기존 v0.1·v0.2 manifest를 새 version으로 다시 쓰지 않는다. manifest는 실행 기록이며 schema 개정을 이유로 바꾸지 않는다.
- v0.3은 minor 확장이다: 기존 version의 규칙과 stage 의미를 바꾸지 않고, 새 stage·method·field를 추가하며, 새 version은 이전 stage를 포함한다. `P2_METHOD_COMPARISON`은 v0.3에서도 `DENSE`와 `HYBRID`만 허용한다(RM3).
- `STAGE_1`~`STAGE_3`은 Phase 1 Benchmark Plan의 stage이므로 schema version과 관계없이 `method = DENSE`만 허용한다(Plan §2).

최소 구조 (v0.1):

```yaml
schema_version: run-manifest-v0.1
run_id: example-stage2-model-a
benchmark_series_id: example-series-001
stage: STAGE_2
status: COMPLETED

inputs:
  benchmark_plan_version: v0.1
  benchmark_plan_path: docs/evaluation/retrieval-benchmark-plan.md
  benchmark_plan_sha256: <lowercase-sha256>
  corpus_version: pilot-v0.1
  corpus_manifest_path: evaluation/corpus/pilot-v0.1/manifest.jsonl
  corpus_manifest_sha256: <lowercase-sha256>
  golden_dataset_version: golden-v1
  golden_dataset_path: evaluation/golden/golden-v1.jsonl
  golden_dataset_sha256: <lowercase-sha256>

controls:
  parser:
    control_id: P0
    implementation: <import-path-or-tool-name>
    version: <package-or-vcs-version>
    config: {}
  chunking:
    control_id: C0
    implementation: <strategy-name>
    version: <implementation-version>
    config: {}
  search_store:
    control_id: S0
    implementation: <library-or-product-name>
    version: <package-or-product-version>
    config: {}

candidate:
  embedding:
    candidate_id: <stable-candidate-id>
    provider: <provider-or-local>
    model: <model-id>
    version: <model-version-or-revision>
    config: {}

retrieval:
  method: DENSE
  k_values: [1, 3, 5]
  k_max: 7

environment:
  source_revision: <git-commit-sha>
  working_tree_dirty: false
  dirty_patch_path: null
  dirty_patch_sha256: null
  hardware:
    cpu: <cpu-description>
    accelerator: null
    memory_bytes: <positive-integer>
  runtime:
    os: <os-description>
    language: Python
    language_version: <python-version>
    dependency_lock_path: <relative-path>
    dependency_lock_sha256: <lowercase-sha256>

evaluation:
  eligible_item_count: 0
  eligible_item_ids: []
  excluded_items: []
  document_eligibility: []

artifacts:
  result_path: evaluation/results/<result-file>
  result_sha256: <lowercase-sha256>

metadata:
  created_at: <RFC3339-UTC-timestamp>
  deviations: []
```

## 4.1 Top-level fields

| Field | Type | Required | 의미 |
|---|---|---:|---|
| `schema_version` | string enum | yes | `run-manifest-v0.1`, `run-manifest-v0.2` 또는 `run-manifest-v0.3` (§4.0) |
| `run_id` | kebab-case string | yes | immutable run identity |
| `benchmark_series_id` | kebab-case string | yes | Benchmark Plan이 정의한 series의 기록 식별자 |
| `stage` | enum | yes | `STAGE_1`, `STAGE_2`, `STAGE_3`; v0.2는 `P2_METHOD_COMPARISON` 추가; v0.3은 `P2_FINAL_RETRIEVAL_COMPARISON` 추가 |
| `status` | enum | yes | `PLANNED`, `RUNNING`, `COMPLETED`, `FAILED` |
| `inputs` | object | yes | versioned corpus/golden/protocol 입력 |
| `controls` | object | conditional | 실제 parser/chunking/store 구성 |
| `candidate` | object | yes | 이 run의 embedding 후보 |
| `retrieval` | object | conditional | 실제 retrieval method와 parameter |
| `environment` | object | yes | source revision, hardware, runtime |
| `evaluation` | object | conditional | eligibility/exclusion 실행 결과 |
| `artifacts` | object | conditional | result artifact 참조 |
| `metadata` | object | yes | 생성 시각과 protocol deviation 기록 |

## 4.2 Input identity

| Field | Type | Required |
|---|---|---:|
| `benchmark_plan_version` | non-empty string | yes |
| `benchmark_plan_path` | repository-relative path | yes |
| `benchmark_plan_sha256` | lowercase SHA-256 | yes |
| `corpus_version` | string \| null | stage-dependent |
| `corpus_manifest_path` | path \| null | stage-dependent |
| `corpus_manifest_sha256` | SHA-256 \| null | stage-dependent |
| `golden_dataset_version` | string \| null | stage-dependent |
| `golden_dataset_path` | path \| null | stage-dependent |
| `golden_dataset_sha256` | SHA-256 \| null | stage-dependent |

version은 각 canonical owner가 선언한 값을 기록하고 path에서 역파생하지 않는다. Stage 2/3에서는 모든 field가 non-null이어야 한다. Stage 1에서는 실제 사용하지 않은 corpus/Golden Dataset field 세 개를 한 묶음으로 모두 `null` 처리한다.

## 4.3 Component record

`controls.parser`, `controls.chunking`, `controls.search_store`는 다음 공통 규칙을 따른다.

```yaml
control_id: P0
implementation: package.module:Implementation
version: 1.2.3
config:
  option: value
```

- `control_id`: run에서 부여한 P0/C0/S0 또는 Stage 3 chunk variant label
- `implementation`: 재실행 시 구현을 식별할 수 있는 package, import path, executable 또는 product 이름
- `version`: package version, product version 또는 immutable VCS revision
- `config`: 실제 전달한 모든 동작 결정 parameter. 빈 설정이면 `{}`를 기록한다.

이 spec은 component의 실제 값을 선택하지 않는다. 이름만 `P0`이라고 쓰고 구현·버전·설정을 생략하면 재현 가능한 기록이 아니다.

## 4.4 Embedding candidate record

```yaml
candidate_id: model-a
provider: local
model: organization/model-name
version: immutable-model-revision
config:
  normalize_embeddings: true
```

`version`은 가능하면 immutable model revision을 사용한다. 이동 가능한 `latest`, 확인되지 않은 별칭 또는 빈 문자열은 허용하지 않는다. API가 immutable revision을 제공하지 않으면 provider가 반환한 model identifier와 호출일을 기록하고 그 한계를 `config` 또는 result metadata에 명시한다.

## 4.5 Retrieval record

```yaml
retrieval:
  method: DENSE
  k_values: [1, 3, 5]
  k_max: 7
```

- `method`: v0.1에서는 `DENSE`만 허용하는 enum. v0.2는 `HYBRID`를 추가한다(§4.5.1). v0.3은 `HYBRID_RERANK`를 추가한다(§4.5.2).
- `k_values`: 실제 실행한 K의 strictly increasing positive integer list
- `k_max`: MRR 평가에 사용한 positive integer 상한이며 `max(k_values)` 이상

### 4.5.1 v0.2 retrieval record

```yaml
retrieval:
  method: HYBRID
  k_values: [1, 3, 5]
  k_max: 7
  candidate_depth: 20
  sparse:
    scoring_id: <SCORING_ID>
    tokenizer_id: <TOKENIZER_ID>
    implementation: package.module:SparseIndex
    version: <immutable-version>
    config:
      k1: 1.2
      b: 0.75
  fusion:
    fusion_id: rrf-k=60
    implementation: package.module:FusionPolicy
    version: <immutable-version>
    config:
      k: 60
```

| Field | `method = DENSE` | `method = HYBRID` |
|---|---|---|
| `candidate_depth` | `null` | positive integer, `>= k_max` |
| `sparse` | `null` | object, 아래 필드 모두 REQUIRED |
| `fusion` | `null` | object, 아래 필드 모두 REQUIRED |

- `candidate_depth`: 각 leg가 가져오고 fusion이 유지하는 document 수. evaluation `K`와 다른 값이며 K는 최종 ranking에만 적용한다.
- `sparse.scoring_id` / `sparse.tokenizer_id`: 구현이 선언한 scoring·tokenizer 식별자를 그대로 기록한다. `scoring_id`는 `+{tokenizer_id}`로 끝나야 한다(scoring 식별자가 자신이 쓴 tokenizer를 명시).
- `sparse.config`: 실제 scoring parameter 전체. BM25 계열(`scoring_id`가 `bm25-`로 시작)은 finite number `k1`, `b`가 REQUIRED이고 `scoring_id`의 `k1=…`, `b=…` 값과 같아야 한다.
- `fusion.fusion_id`: 구현이 선언한 fusion 식별자. RRF(`rrf-`로 시작)는 `config.k`(finite positive number)가 REQUIRED이고 `fusion_id = rrf-k={k}`(`k`를 `%g` 형식으로 쓴 값)와 같아야 한다.
- `implementation`/`version`은 §4.3 component record 규칙(immutable version, moving alias 금지)을 따른다.
- DENSE run에 hybrid 전용 필드 값이 있거나 HYBRID run에 하나라도 빠지면 모순된 기록이며 RM7 오류다.

### 4.5.2 v0.3 retrieval record

```yaml
retrieval:
  method: HYBRID_RERANK
  k_values: [1, 3, 5]
  k_max: 7
  candidate_depth: 20
  sparse: {...}                  # §4.5.1
  fusion: {...}                  # §4.5.1
  reranker:
    reranker_id: <stable-reranker-id>
    provider: <provider-or-local>
    model: <model-id>
    revision: <full-40-hex-model-commit-sha>
    implementation: package.module:RerankerAdapter
    version: <immutable-adapter-version>
    config:
      dtype: float16
      device: cuda
      max_pair_tokens: 2048
      trust_remote_code: false
      score_semantics: <non-empty-string>
      input_semantics: <non-empty-string>
```

method별 null 불변식(v0.3의 모든 retrieval record는 `candidate_depth`, `sparse`, `fusion`, `reranker` key를 모두 가진다):

| Field | `DENSE` | `HYBRID` | `HYBRID_RERANK` |
|---|---|---|---|
| `candidate_depth` | `null` | positive integer, `>= k_max` | positive integer, `>= k_max` |
| `sparse` | `null` | object (§4.5.1) | object (§4.5.1) |
| `fusion` | `null` | object (§4.5.1) | object (§4.5.1) |
| `reranker` | `null` | `null` | object, 아래 필드 모두 REQUIRED |

- `candidate_depth`는 reranker가 보는 후보 수이기도 하다. evaluation `K`와 다른 값이며 K는 최종(재정렬 후) ranking에만 적용한다.
- `reranker.revision`: 모델 snapshot의 immutable identity. 40자리 lowercase hex Git commit SHA여야 한다. 이동 가능한 이름(`main`, `latest`)이나 짧은 SHA는 허용하지 않는다(RM1, RM5).
- `reranker.version`: 이 run이 실행한 **adapter 구현**의 immutable version(예: `git-blob:<sha1>`). `revision`(모델)과 구분한다. moving alias 금지(RM5).
- `reranker.config`: 실제 전달한 모든 동작 결정 parameter. 아래 field는 REQUIRED이고 그 밖의 key는 허용한다. 모든 수치는 finite여야 한다(RM7).
  - `dtype` ∈ {`float16`, `bfloat16`, `float32`}, `device` ∈ {`cuda`, `cpu`}: 어휘 검사다.
  - `max_pair_tokens`: positive integer. `trust_remote_code`: boolean. `score_semantics`, `input_semantics`: non-empty string.
- **Owner 구분.** 이 spec은 위 구조만 검사한다. 어떤 model / revision / dtype / max_pair_tokens가 기대값인지, 그 값이 benchmark 조건에 맞는지는 benchmark protocol이 소유하고 protocol validator가 검사한다. manifest spec은 특정 reranker를 hard-code하지 않는다.
- **device 기록의 owner.** `reranker.config.device`는 compute device의 **종류**(`cuda` / `cpu`)이고, 물리 장치의 식별(GPU 모델, 메모리)은 `environment.hardware.accelerator`가 유일한 owner다. accelerator 이름을 reranker config에 중복 기록하지 않는다. `device = cuda`이면 `environment.hardware.accelerator`는 non-null이어야 한다(RM7).
- manifest는 실제 실행 구성을 기록하며 reranker 선정 근거(후보 비교, smoke 결과)를 복제하지 않는다.

## 4.6 Paths and hashes

- 모든 repository artifact path는 repository root 기준 상대 경로다.
- 절대 경로와 repository 밖으로 나가는 `..` path는 금지한다.
- SHA-256은 대상 bytes의 lowercase 64자리 hex digest다.
- `COMPLETED` run의 입력과 결과 artifact는 path가 존재하고 hash가 일치해야 한다.
- `PLANNED`/`RUNNING` run의 아직 생성되지 않은 result는 `result_path`만 예약할 수 있으며 `result_sha256`은 `null`이다.

## 4.7 Metadata and deviations

```yaml
metadata:
  created_at: "2026-01-01T00:00:00Z"
  deviations:
    - field: retrieval.k_values
      reason: <why-the-protocol-default-was-not-used>
```

- `created_at`: UTC의 RFC 3339 timestamp string
- `deviations`: protocol 기본값 또는 기본 절차와 달라진 field path와 사유의 목록
- deviation이 없으면 빈 list `[]`를 기록한다.
- 실제 값은 원래 canonical field에 기록하고 `deviations`에는 값 변경의 사유만 기록한다.

---

# 5. Stage-specific Requirements

## 5.1 Stage 1

Stage 1은 operability와 hard constraint 중심의 cheap screening이다. project-specific quote-passage proxy의 sample selection, quality diagnostic 및 판정 의미는 Retrieval Benchmark Plan §6.1이 소유한다.

- `candidate.embedding`: REQUIRED
- `controls`: 실제 사용한 component만 기록. 사용하지 않은 control은 `null` 가능
- `retrieval`: retrieval을 실행했다면 REQUIRED, 실행하지 않았다면 `null`
- `inputs.corpus_*`, `inputs.golden_dataset_*`: 사용했다면 실제 값, 사용하지 않았다면 `null`
- `evaluation`: GoldenItem evaluability를 계산했다면 REQUIRED, 아니면 `null`
- screening `PASS`/`BLOCKED`/`FAIL`과 사유, frozen sample identity/hash 및 proxy 관찰값은 result artifact에 저장한다.

Stage 1 candidate 판정과 manifest `status`는 서로 다른 축이다. candidate 판정의 의미는 Retrieval Benchmark Plan §6.1이 소유하고, `status`는 run 자체의 실행 생명주기만 나타낸다.

| Candidate 판정 | Manifest `status` | 의미 |
|---|---|---|
| `PASS` 또는 `FAIL` | `COMPLETED` | screening 절차가 정상적으로 끝나 판정을 완료했다 |
| `BLOCKED` | `PLANNED` 또는 `RUNNING` | 원인 해소 후 아직 시작하지 않은 재시도는 `PLANNED`, 같은 run을 재개할 예정이면 `RUNNING` |
| 판정 없음 | `FAILED` | screening 코드나 infrastructure가 중단되어 candidate 판정을 완료하지 못했다 |

따라서 candidate `FAIL`은 manifest `status = FAILED`를 뜻하지 않는다. `status = FAILED`인 Stage 1 result artifact에는 `PASS`/`BLOCKED`/`FAIL` candidate 판정을 기록하지 않고 실패 로그를 참조한다.

## 5.2 Stage 2

- `inputs`의 corpus와 Golden Dataset version/path/hash: REQUIRED
- `controls.parser.control_id = P0`: REQUIRED
- `controls.chunking.control_id = C0`: REQUIRED
- `controls.search_store.control_id = S0`: REQUIRED
- `candidate.embedding`: REQUIRED이며 run 간 유일한 후보 축
- `retrieval.method = DENSE`, `k_values`, `k_max`: REQUIRED
- `evaluation`: REQUIRED
- `status = COMPLETED`이면 result artifact path/hash: REQUIRED

## 5.3 Stage 3

- Stage 2의 corpus, Golden Dataset, P0, S0, K/K_max를 유지한다.
- `controls.chunking`에는 해당 조합에서 실제 사용한 C0/C1… config를 기록한다.
- `candidate.embedding`에는 해당 조합의 실제 embedding 후보를 기록한다.
- embedding과 chunking은 Stage 3 matrix의 비교 변수다.
- `evaluation`과 completed result artifact: Stage 2와 동일하게 REQUIRED

Stage 3에서 chunking이 변수라는 사실은 `controls.chunking`의 기록 위치를 바꾸지 않는다. `controls`는 pipeline component의 실제 구성 위치이고, stage별 frozen/variable 역할은 Benchmark Plan과 이 절이 결정한다.

## 5.4 P2_METHOD_COMPARISON (v0.2)

Phase 2 method comparison의 비교 조건은 `phase2-hybrid-benchmark-protocol.md`가 소유한다. 이 stage의 run은:

- `schema_version = run-manifest-v0.2`
- `inputs.benchmark_plan_*`: Phase 2 protocol 문서의 version/path/hash
- `inputs`의 corpus와 Golden Dataset version/path/hash: REQUIRED
- `controls.parser = P0`, `controls.chunking = C0`, `controls.search_store = S0`: REQUIRED
- `candidate.embedding`: REQUIRED (series 안에서 고정)
- `retrieval.method ∈ {DENSE, HYBRID}`, `k_values`, `k_max`, §4.5.1 필드: REQUIRED
- `evaluation`: REQUIRED
- `status = COMPLETED`이면 result artifact path/hash: REQUIRED

## 5.5 P2_FINAL_RETRIEVAL_COMPARISON (v0.3)

Phase 2 final retrieval comparison의 비교 조건은 `phase2-final-retrieval-benchmark-protocol.md`가 소유한다. 이 stage의 run은:

- `schema_version = run-manifest-v0.3`
- `inputs.benchmark_plan_*`: final protocol 문서의 version/path/hash
- `inputs`의 corpus와 Golden Dataset version/path/hash: REQUIRED
- `controls.parser = P0`, `controls.chunking = C0`, `controls.search_store = S0`: REQUIRED
- `candidate.embedding`: REQUIRED (series 안에서 고정)
- `retrieval.method ∈ {DENSE, HYBRID, HYBRID_RERANK}`, `k_values`, `k_max`, §4.5.1·§4.5.2 필드: REQUIRED
- `evaluation`: REQUIRED
- `status = COMPLETED`이면 result artifact path/hash: REQUIRED

---

# 6. Frozen Controls vs Candidate Variables

| Stage | Frozen | Variable |
|---|---|---|
| Stage 1 | 실행 전 명시된 screening 조건 | embedding candidate |
| Stage 2 | corpus, golden, P0, C0, S0, K, K_max, environment budget | embedding candidate |
| Stage 3 | corpus, golden, P0, S0, K, K_max | embedding candidate, chunking config |
| P2_METHOD_COMPARISON | corpus, golden, P0, C0, S0, embedding candidate, K, K_max, HYBRID run 사이의 sparse/fusion/`candidate_depth` | `retrieval.method` |
| P2_FINAL_RETRIEVAL_COMPARISON | corpus, golden, P0, C0, S0, embedding candidate, K, K_max, HYBRID와 HYBRID_RERANK 사이의 sparse/fusion/`candidate_depth` | `retrieval.method` (HYBRID_RERANK만 `reranker`를 가진다) |

Run Manifest는 각 run의 실제 값을 기록한다. 여러 manifest의 값이 이 표의 frozen 조건을 충족하는지는 validator가 series 단위로 검사한다.

관련 ADR이 Accepted되기 전에 기록한 P0/C0/S0는 잠정 benchmark control이며 production 채택을 뜻하지 않는다(retrieval-benchmark-plan §5.1).

---

# 7. Benchmark Series Recording

`benchmark_series`의 의미와 비교 규칙은 retrieval-benchmark-plan §5.3/§11 OQ3이 소유한다. 이 문서는 그 의미를 다음 필드로 기록한다.

```yaml
benchmark_series_id: example-series-001
```

## 7.1 Field contract

- REQUIRED
- lowercase kebab-case string
- 같은 비교 series에 속하는 모든 run에서 동일
- 다른 series가 기존 ID를 재사용하면 안 됨
- series는 하나의 benchmark 정의(Benchmark Plan §5.3의 shared field 집합과 그것을 소유한 protocol 문서)이고, 같은 정의를 새 source revision에서 다시 실행하는 것은 다른 series가 아니라 **같은 series의 새 execution attempt**다. 예: 실패한 canonical attempt가 quarantine된 뒤의 FULL 재실행은 같은 ID를 쓴다. attempt를 구별하는 별도 field는 없다. attempt는 `environment.source_revision`, `run_id`(revision 앞 8자리를 포함하는 형태를 protocol이 정한다)와 result SHA-256으로 식별하며, 한 collection(직접 비교 단위)은 한 attempt의 run만 담는다. 같은 series·같은 method를 기록하는 run이 한 collection에 둘 이상 있으면 RM6이 거부한다
- `benchmark_series_id` 자체에서 stage, 날짜, model 또는 control 값을 역파생하지 않음

ID 재사용 여부는 manifest 한 파일만으로 판정할 수 없다. 개별 manifest의 schema validation과 series collection validation을 의도적으로 분리하며, collection validator가 재사용 또는 shared-field 충돌을 발견하면 ERROR를 내고 해당 ID의 직접 비교 grouping을 거부한다.

## 7.2 Series validation input

Run Manifest validator는 동일 `benchmark_series_id`의 manifest 집합을 읽어 Benchmark Plan §5.3이 정의한 shared field와 stage별 예외를 검사한다. 이 spec은 series 의미를 새로 정의하지 않으며, 검사에 필요한 실제 값을 빠짐없이 기록하도록 요구한다.

---

# 8. Eligibility and Exclusion Recording

Eligibility와 evaluability의 계산 의미는 retrieval-benchmark-plan §4가 소유한다. Run Manifest는 계산 결과와 근거를 기록한다.

## 8.1 Document eligibility

```yaml
document_eligibility:
  - document_id: afterschool-fee-2026-s1
    eligible: false
    reason_code: PARSER_UNSUPPORTED_SOURCE_TYPE
    detail: parser does not support HWP
```

- corpus manifest의 모든 document를 정확히 한 번 기록한다.
- `eligible = true`이면 `reason_code`와 `detail`은 `null`이다.
- `eligible = false`이면 `reason_code`는 REQUIRED다.
- `detail`은 자유 텍스트 진단이며 canonical corpus metadata를 변경하지 않는다.

Document exclusion reason enum:

```
PARSER_UNSUPPORTED_SOURCE_TYPE
PARSE_FAILED
EMPTY_PARSED_CONTENT
INVALID_PARSED_OUTPUT
```

새 이유가 필요하면 실제 실패 사례를 근거로 이 canonical enum을 먼저 수정한다. 임의 문자열로 우회하지 않는다.

## 8.2 GoldenItem exclusion

```yaml
excluded_items:
  - item_id: example-question-001
    reason_code: UNANSWERABLE
    blocking_document_ids: []
    detail: null
```

Item exclusion reason enum:

```
UNANSWERABLE
NO_ELIGIBLE_EVIDENCE_GROUP
```

- `UNANSWERABLE`은 golden-dataset-spec의 derived answerability에 따라 v0.1 retrieval scoring에서 제외된 경우다.
- `NO_ELIGIBLE_EVIDENCE_GROUP`은 answerable item이지만 해당 run에서 eligible한 evidence group이 없는 경우다.
- `blocking_document_ids`는 exclusion에 직접 기여한 corpus document ID만 기록한다.
- Golden Dataset ground truth를 변경하거나 item을 조용히 삭제해서는 안 된다.

## 8.3 Counts and identity

`eligible_item_count`는 `eligible_item_ids`의 길이와 같아야 한다. Golden Dataset의 모든 item은 `eligible_item_ids` 또는 `excluded_items[].item_id` 중 정확히 한 곳에 나타나야 한다.

---

# 9. Reproducibility Requirements

## 9.1 Source revision

- `source_revision`: 실행 코드를 식별하는 full Git commit SHA
- `working_tree_dirty`: 실행 당시 tracked/untracked code 변경 존재 여부
- `working_tree_dirty = true`이면 `dirty_patch_path`와 `dirty_patch_sha256`을 기록해야 한다.
- `working_tree_dirty = false`이면 두 dirty patch field는 모두 `null`이어야 한다.
- 재현 가능한 canonical baseline은 clean revision에서 실행하는 것을 원칙으로 한다.

## 9.2 Runtime

최소 다음을 기록한다.

- OS 및 architecture
- language/runtime와 정확한 version
- dependency lock 또는 동등한 immutable dependency snapshot의 path와 SHA-256
- random seed를 사용하는 component의 seed를 해당 component `config`에 기록

`COMPLETED` 또는 `FAILED`인 clean run(`working_tree_dirty = false`)의
`dependency_lock_sha256`은 validator를 실행하는 현재 checkout의 파일이 아니라
기록된 source snapshot의 Git blob
`<source_revision>:<dependency_lock_path>` bytes를 식별한다. 이후 revision에서 같은
path의 lock이 변경되어도 historical run의 environment provenance는 변경되지 않는다.
Validation environment는 recorded `source_revision`을 포함한 Git history/object를
제공해야 한다. 해당 object가 unavailable하면 RM11은 fail-closed하며, shallow
checkout이라는 이유로 current checkout의 dependency lock을 fallback으로 사용하지
않는다.

Dirty historical run은 source revision과 dirty patch만으로 exact dependency-lock
bytes를 재구성할 수 있다는 별도 계약이 없다. 따라서 충분한 reconstruction
provenance가 정의되기 전까지 validator는 current working tree를 fallback으로 쓰거나
patch를 추측해 적용하지 않고 dependency-lock 검증을 fail-closed한다.

## 9.3 Hardware

최소 CPU, accelerator 유무/모델, 사용 가능 memory를 기록한다. latency 또는 throughput을 비교하는 run은 같은 측정 단위와 runtime 조건을 result artifact에 기록해야 한다.

민감한 host name, user name, API key, access token 또는 credential은 Run Manifest에 기록하지 않는다.

---

# 10. Result Artifact References

Run Manifest는 artifact의 위치와 byte identity를 기록한다. 이 문서의 §10.1은 Stage 1 result의 최소 schema도 소유하며, metric 의미와 판정 기준은 Benchmark Plan §6.1을 참조한다.

```yaml
artifacts:
  result_path: evaluation/results/example-stage2-model-a.json
  result_sha256: <lowercase-sha256>
```

- `result_path`는 `evaluation/results/` 내부의 repository-relative path다.
- `COMPLETED` run에서는 path와 SHA-256이 REQUIRED이며 실제 파일과 일치해야 한다.
- `FAILED` run은 실패 로그 artifact를 같은 방식으로 참조해야 한다.
- 하나의 result artifact를 여러 `run_id`가 공유하지 않는다.
- Stage 2/3 metric result field와 aggregation schema는 별도 result contract가 생기기 전까지 Open Question이다.

## 10.1 Stage 1 Result Contract v1

UTF-8 JSON object로 기록한다. 아래 field는 모두 REQUIRED이며 명시한 경우에만 `null`을 허용한다. 모든 object는 unknown field를 거부한다. `schema_version = "1"`, `stage = "STAGE_1"`이다. 이는 candidate 판정 artifact이며 infrastructure `FAILED` 로그 schema가 아니다. §5.1의 manifest 상태와 candidate 판정 구분은 유지한다.

| Field | 최소 기록 형식 |
|---|---|
| `candidate` | `model_id`: nonempty string, `revision`: full 40-character lowercase Git SHA, `config_sha256`: 사전 고정한 candidate config의 SHA-256 |
| `sample` | `sample_id`, repository-relative `path`, `sha256`; frozen Stage 1 sample과 일치 |
| `source_golden`, `source_corpus` | 각각 `{path, sha256}`; 실제 Golden bytes 및 corpus manifest bytes와 일치 |
| `status` | `PASS \| FAIL \| BLOCKED`만 허용 |
| `health` | `{status: PASS \| FAIL \| NOT_COMPLETED, repeated_input_exact: boolean \| null}`; Plan §6.1 health 검사 결과이며 반복 입력 차이는 관찰값 |
| `per_item` | 아래 per-item object 배열; sample의 모든 `golden_id`를 정확히 한 번, ID 오름차순으로 기록 |
| `aggregate_proxy` | 아래 aggregate object; per-item에서 재계산하여 일치 검증 |
| `error` | `null` 또는 `{code: nonempty string, detail: nonempty string}`; query/quote 원문을 오류 메시지에 복제하지 않음 |
| `environment` | `{os, architecture, python, dependency_lock: {path, sha256}, cpu, accelerator: string \| null, available_memory_bytes: nonnegative integer}`; 문자열은 nonempty, runtime version은 정확한 값 |
| `provenance` | `{source_revision, working_tree_dirty, dirty_patch: {path, sha256} \| null, benchmark_plan: {path, sha256}, observed_at}`; §9의 full Git SHA/boolean/dirty patch 조건, `observed_at`은 관찰 시각 문자열 |
| `operational_observations` | `{name, value: number \| null, unit, reason: string \| null}` 배열; 아래 필수 관찰명을 한 번씩 이름순으로 기록 |
| `external_observation` | `{records: [{source, task, version, config, date, observation}], reason: string \| null}`; record 값은 nonempty string. 공개 근거 부재는 빈 배열과 N/A 사유로 기록하며 FAIL 근거가 아님 |

모든 SHA-256은 64-character lowercase hex다. candidate config hash는 실제 frozen config object의 UTF-8 JSON(`sort_keys=true`, `ensure_ascii=false`, compact separators, non-finite 금지, trailing newline 없음) bytes로 계산한다. tokenizer/custom-code revision과 encoding을 포함한 config는 candidate 등록값과 일치해야 한다. 현재 등록 config 구현은 `scripts/stage1_candidates.py`이며 결과에 config 원문을 복제하지 않는다.

Per-item object:

- `golden_id`: sample에 속하는 nonempty string.
- `positive_passage_identities`, `negative_passage_identities`: Plan §6.1의 기존 locator 배열을 lexical key 오름차순으로 기록한다. positive는 하나 이상이며 모든 alternative group의 quote passage를 보존한다. source Golden hash와 함께 resolve하고 canonical pool과 정확히 일치해야 한다.
- `ranked_passages`: `{identity: locator, score: finite number}` 배열. 계산 완료 시 positive/negative union을 중복 없이 모두 포함하고 Plan §6.1 total order를 따른다. score는 계산값을 반올림 없이 기록한다.
- `first_relevant_rank`: positive integer 또는 `null`.
- `positive_score`, `negative_score`, `pair_margin`: finite number 또는 `null`; `pair_ordered`: boolean 또는 `null`.
- `reason`: `null`, `NO_ELIGIBLE_NEGATIVE`, `NOT_COMPUTED` 중 하나. 계산 전/실패로 산출하지 못한 item은 `NOT_COMPUTED`, 빈 ranking과 모든 numeric/boolean proxy `null`로 남긴다. negative가 없으면 positive score와 ranking은 기록하고 나머지 proxy는 `null`, reason은 `NO_ELIGIBLE_NEGATIVE`다. 그 외 계산 완료 item은 reason이 `null`이다.

Aggregate object는 `computed_count`, `evaluable_count`, `not_computed_count`, `no_eligible_negative_count`, `pair_ordered_count`(모두 nonnegative integer), `first_relevant_ranks`(오름차순 positive integer 배열), `pair_margins`(오름차순 finite number 배열), `pair_ordered_rate`(count/evaluable count, 분모 0이면 `null`)다. 분포 배열은 multiplicity를 유지한다. evaluable은 계산 완료하고 negative가 있는 query이며, 제외/N/A 사유는 per-item에 보존한다. 새 품질 threshold를 도입하지 않는다.

`PASS`는 health `PASS`, 모든 item 계산 완료, 반복 입력 관찰 boolean, `error = null`을 요구한다. `FAIL`은 health `FAIL`, `BLOCKED`는 health `NOT_COMPLETED`이며 두 상태 모두 nonempty error code/detail을 요구한다. 미완료 proxy를 0으로 채우지 않는다. validator는 기록의 정합성을 검증할 뿐 실제 health 측정 여부를 증명하지 않는다.

필수 operational 관찰명/단위는 `successful_calls`/`count`, `retry_count`/`count`, `wall_time`/`seconds`, `throughput`/`vectors/second`, `peak_ram`/`bytes`, `peak_vram`/`bytes`다. 값은 nonnegative이며 count/bytes는 integer다. 미측정 또는 N/A는 `value = null`과 nonempty `reason`으로 명시한다. 측정값이 있으면 reason은 `null`이다. 이를 측정 완료나 실제 실행 readiness로 해석하지 않는다. hard constraint는 Plan §6.1대로 사전 선언된 경우에만 적용한다.

이 여섯 field의 Stage 1 측정 범위는 다음과 같다. `successful_calls`는 정상 반환한 embedding 호출 수이며 현재 batch-one runner에서는 반환 vector 수와 같다(반복 입력 검사 호출도 포함). `retry_count = 0`이며 자동 재시도하지 않는다. `wall_time`은 candidate 실행 시작부터 model load, input resolve, health/proxy 계산 및 관찰 종료까지의 monotonic elapsed seconds다. 최종 result의 검증/직렬화/파일 저장은 측정 종료 뒤 수행한다. `throughput = successful_calls / wall_time`으로 전체 실행 비용을 포함한 vectors/second를 기록하며 elapsed가 0이면 null과 사유를 기록한다. `peak_ram`은 process lifetime peak RSS의 bytes다(Linux `ru_maxrss` KiB × 1024); candidate별 새 process에서 실행하며 interval delta나 시스템 전체 RAM으로 해석하지 않는다. `peak_vram`은 model load 전에 CUDA peak counter를 reset하고 관찰 종료에 읽은 해당 device의 PyTorch peak allocated bytes다. reserved memory나 다른 process의 GPU 사용량은 포함하지 않는다. CPU 실행 또는 수집 불가 시 null과 사유를 기록한다. 이 측정값들은 PASS/FAIL 기준이 아니다.

Deterministic serialization은 JSON key 정렬, `ensure_ascii=false`, 2-space indent, LF 및 끝의 단일 LF, non-finite 금지다. 위 배열 순서를 강제하며 external record 배열은 각 record의 같은 canonical JSON bytes 오름차순이다. 같은 입력·관찰값은 같은 bytes가 되어야 하며 현재 시각/무작위 ID를 serializer가 삽입하지 않는다. 결과 SHA-256은 이 **최종 파일 bytes**에서 계산하고 artifact 내부 self-hash로 넣지 않는다. 기존 §10의 path/hash 참조 규칙을 그대로 쓰며 기존 파일을 덮어쓰지 않는다.

구현/validator는 `scripts/stage1_results.py`다. schema 검사 후 frozen input/config identity, passage pool/order/rank, proxy 및 aggregate, 상태 조합, 실제 dependency/plan/dirty patch의 path/hash를 검증한다. duplicate JSON keys, non-canonical bytes, unknown status/field, non-finite, 누락 item 또는 임의 passage를 거부한다. Golden query/quote bytes는 source Golden hash로 묶고 원문을 결과에 중복 저장하지 않는다. 이 검증은 Run Manifest의 RM-series/collection 검증을 대체하지 않는다.

## 10.2 P2 Result Integrity (v0.2)

`stage = P2_METHOD_COMPARISON`인 COMPLETED run의 result artifact는 RM11의 파일 SHA-256 일치에 더해 다음을 만족해야 한다.

- `scripts/phase2_integrity.py`의 `verify_run`을 통과한다: canonical serialization bytes, `schema_version = phase2-method-run-v1`, `computation_sha256`, `payload_sha256`, method·run_id 일관성
- `run_class = CANONICAL`이다. diagnostic run은 manifest를 갖지 않는다.
- manifest의 run_id, series, protocol·corpus·Golden identity, controls, candidate, retrieval record, evaluation, source revision/dirty flag, hardware/runtime 기록이 result artifact 값과 같다.

파일 hash만 맞추는 것으로는 부족하다. 생성 후 수정한 result에 새 manifest hash를 붙여도 seal 또는 mirror 검사에서 거부된다. Dense·Hybrid·comparison의 pair 일치는 `phase2-hybrid-benchmark-protocol.md` §11.3의 최종 validator가 검사한다.

## 10.3 P2 Final Result Integrity (v0.3)

`stage = P2_FINAL_RETRIEVAL_COMPARISON`인 COMPLETED run의 result artifact는 RM11의 파일 SHA-256 일치에 더해 `scripts/phase2_final_integrity.py`의 `verify_run`을 통과해야 한다: canonical serialization bytes, `schema_version = phase2-final-method-run-v1`, `computation_sha256`, `payload_sha256`, method·run_id 일관성, method별 null 불변식, canonical run의 protocol-frozen 값, clean source provenance. `run_class = CANONICAL`이어야 하고 manifest의 값(run_id, series, protocol·corpus·Golden identity, controls, candidate, retrieval record(reranker 포함), evaluation, source revision, hardware/runtime)이 result artifact와 같아야 한다. result artifact의 내용 계약은 final protocol §11.4가 소유한다. 세 run과 comparison의 pair 일치는 그 protocol §12의 최종 validator가 검사한다.

---

# 11. Validation Invariants

검증 입력 범위는 다음과 같이 나뉜다.

- manifest-scoped: manifest 한 파일과 그 파일이 참조하는 source/artifact를 검사
- collection-scoped: 여러 manifest를 모아 identity, series consistency 또는 artifact 공유 여부를 검사

RM1, RM3~RM5, RM7~RM10, RM12는 manifest-scoped다. RM2의 `run_id` uniqueness·재사용 검사, RM6 전체, RM11의 result artifact 공유 검사는 collection-scoped이며 별도 collection validator가 manifest 집합을 입력으로 검사한다.

## RM1. YAML and Schema Validity

각 manifest는 유효한 YAML object이며 unknown top-level field 없이 schema에 부합해야 한다.

## RM2. Run Identity and Filename

`run_id`는 unique·immutable·kebab-case이고 파일명 `run-{run_id}.yaml`과 일치해야 한다.

## RM3. Stage and Status Validity

`stage`와 `status`는 enum 값이어야 하며 §5의 stage별 required/nullable 조건을 만족해야 한다. `STAGE_1`~`STAGE_3`의 `retrieval.method`는 `DENSE`여야 한다(§4.0). `P2_METHOD_COMPARISON`의 method는 `DENSE` 또는 `HYBRID`여야 하고(§5.4), `HYBRID_RERANK`는 `P2_FINAL_RETRIEVAL_COMPARISON`에서만 기록한다(§5.5).

Stage 1은 §5.1의 서로 다른 두 상태 축을 다음과 같이 검증한다.

- candidate 판정이 `PASS` 또는 `FAIL`이면 `status = COMPLETED`여야 한다.
- candidate 판정이 `BLOCKED`이면 `status`는 `PLANNED` 또는 `RUNNING`이어야 한다.
- `status = FAILED`이면 candidate 판정은 없어야 하며 RM11에 따른 실패 로그 artifact를 참조해야 한다.
- 위 조합을 위반하면 ERROR다.

## RM4. Input Identity

사용한 Benchmark Plan, corpus와 Golden Dataset의 version/path/hash는 해당 source artifact와 일치해야 한다. Run Manifest가 protocol, corpus 또는 Golden ground truth를 재정의하면 ERROR다.

corpus identity 3필드(`corpus_version`, `corpus_manifest_path`, `corpus_manifest_sha256`)와 Golden Dataset identity 3필드(`golden_dataset_version`, `golden_dataset_path`, `golden_dataset_sha256`)는 각각 하나의 묶음이다. 각 묶음은 모두 null이거나 모두 non-null이어야 하며 일부만 null이면 ERROR다. Stage 2/3에서는 두 묶음 모두 non-null이어야 한다.

## RM5. Reproducible Component Configuration

사용한 parser, chunking, search store 및 embedding은 구현·version·전체 동작 결정 config를 기록해야 한다. control label만 기록하면 ERROR다.

## RM6. Frozen-Control Consistency (series-scoped)

> 이 invariant는 동일 `benchmark_series_id`를 공유하는 manifest 집합을 입력으로 받는 collection validator가 검사한다(§7.2 참조).

동일 benchmark series의 run은 Benchmark Plan과 §5/§6이 요구하는 frozen field가 같아야 한다. 허용되지 않은 차이가 있으면 동일 series 비교를 거부한다.

`P2_METHOD_COMPARISON` run은 추가로 C0 chunking 구성과 embedding candidate가 같아야 하고, 같은 series의 HYBRID run끼리는 `candidate_depth`, `sparse`, `fusion`이 같아야 한다. 다른 hybrid 설정은 별도 series(tuning experiment)다.

`P2_FINAL_RETRIEVAL_COMPARISON` run은 같은 C0 chunking 구성과 embedding candidate를 가져야 하고, HYBRID와 HYBRID_RERANK run은 `candidate_depth`, `sparse`, `fusion`이 같아야 한다(DENSE는 이 필드가 `null`이므로 제외한다). 같은 series에서 한 method는 하나의 run으로만 기록된다.

**C0 구현 식별자가 바뀐 경우.** 위 RM6 비교에서 "C0 chunking 구성"은 `controls.chunking` 전체, 즉 `control_id`·`implementation`·`version`·`config`다. 같은 `control_id: C0`와 같은 `config`라도 `implementation` 또는 `version`(예: `git-blob:<sha1>`로 기록한 chunking 구현의 blob)이 다르면 같은 구성이 아니며 같은 series로 비교하지 않는다. 규칙은 다음과 같다.

- 이미 기록된 manifest와 result artifact는 기록된 `implementation`·`version`·source snapshot 그대로 유효하다. 이 규칙으로 고치거나 재해석하거나 새 구현으로 다시 쓰지 않는다.
- 새 C0 구현 식별자를 쓰는 실험은 새 `benchmark_series_id`의 새 series다. 새 결론은 그 series 안에서 필요한 method 전체(`P2_METHOD_COMPARISON`이면 DENSE·HYBRID, `P2_FINAL_RETRIEVAL_COMPARISON`이면 DENSE·HYBRID·HYBRID_RERANK)를 같은 새 식별자와 같은 `config`로 실행해 얻는다. 기존 series에 새 식별자의 run 하나를 섞거나, 기존 series의 run 일부를 새 series로 옮기지 않는다.
- 서로 다른 C0 식별자의 series 사이에서는 순위나 metric 차이를 직접 비교하지 않는다. 두 series를 나란히 보여 주는 보고는 각 series의 C0 `implementation`·`version`과 입력 동등성의 근거(예: 동일 입력에서 chunk payload 동일성 검증)를 함께 적되, 그것이 같은 series라는 뜻은 아니다.
- 새 식별자의 run은 clean working tree에서 커밋된 구현의 identity를 기록한다(`working_tree_dirty = false`). 미커밋 작업 트리의 blob은 실험의 identity가 될 수 없다.

이 규칙은 `scripts/run_manifest.py`의 RM6 collection validator가 이미 `controls.chunking` 전체를 비교하는 동작을 명문화한 것이며, 검증 동작을 바꾸지 않는다.

## RM7. Retrieval Parameter Validity

`k_values`는 unique positive integer의 strictly increasing list이며 `k_max >= max(k_values)`여야 한다. 실제 값이 Benchmark Plan 기본값과 다르면 `metadata.deviations`에 field와 사유를 기록해야 한다.

v0.2에서는 §4.5.1의 method별 조건도 RM7이 검사한다: HYBRID는 `candidate_depth`/`sparse`/`fusion`이 모두 있고 `candidate_depth >= k_max`이며 scoring/tokenizer/fusion 식별자가 config와 일치해야 한다. DENSE는 세 필드가 모두 `null`이어야 한다.

v0.3에서는 §4.5.2의 조건도 RM7이 검사한다: HYBRID_RERANK는 HYBRID의 모든 조건에 더해 `reranker`가 non-null이어야 하고, DENSE와 HYBRID는 `reranker`가 `null`이어야 한다. reranker `config`에는 non-finite 수치가 없어야 하고(RM7), `version`·`revision`은 moving alias가 아니어야 하며(RM5), `device = cuda`이면 `environment.hardware.accelerator`가 있어야 한다. 필드 누락·type·`revision` 형태·`dtype`/`device` 어휘 오류는 schema 오류(RM1)다.

## RM8. Document Eligibility Completeness

Stage 2/3에서는 corpus manifest의 모든 document가 `document_eligibility`에 정확히 한 번 나타나야 한다. 제외 document에는 enum reason이 있어야 한다.

## RM9. Item Partition Integrity

Stage 2/3에서는 Golden Dataset의 모든 item이 eligible 또는 excluded 중 정확히 한쪽에 있어야 하며 `eligible_item_count`는 실제 eligible ID 수와 같아야 한다.

## RM10. Exclusion Semantics

Item exclusion은 Benchmark Plan §4의 evaluability와 일치해야 한다. parser 한계를 retrieval miss로 채점하거나 ground truth를 바꾸어 통과시키면 ERROR다.

## RM11. Artifact Integrity

completed/failed run의 required artifact path는 허용된 디렉터리 안에 존재하고 기록된 SHA-256과 일치해야 한다. 단, dependency lock의 path/existence/bytes는 current working tree가 아니라 아래 historical Git blob 규칙을 따른다. 다른 run이 같은 result artifact를 공유하면 ERROR다. `P2_METHOD_COMPARISON` run은 §10.2도, `P2_FINAL_RETRIEVAL_COMPARISON` run은 §10.3도 만족해야 한다.

Clean terminal run의 dependency lock은 §9.2에 따라 recorded `source_revision`의 Git
blob으로 resolve한다. revision/object/path가 없거나 Git lookup이 실패하거나 blob
SHA-256이 기록값과 다르면 ERROR다. 현재 checkout의 동일 path는 이 비교의 입력이
아니다. Dirty terminal run의 exact lock bytes를 재구성할 수 없으면 ERROR다.

## RM12. Secret Prohibition

Manifest와 version-controlled artifact에 credential, token 또는 secret을 저장하면 ERROR다.
Clean terminal run의 dependency lock에 대한 이 검사는 RM11이 resolve한 같은
historical Git blob bytes를 사용한다.

---

# 12. Minimal Valid Examples

아래 값은 schema 설명용 fixture이며 기술 선택이 아니다.

## 12.1 Stage 1

```yaml
schema_version: run-manifest-v0.1
run_id: example-stage1-model-a
benchmark_series_id: example-series-001
stage: STAGE_1
status: PLANNED
inputs:
  benchmark_plan_version: v0.1
  benchmark_plan_path: docs/evaluation/retrieval-benchmark-plan.md
  benchmark_plan_sha256: "0000000000000000000000000000000000000000000000000000000000000000"
  corpus_version: null
  corpus_manifest_path: null
  corpus_manifest_sha256: null
  golden_dataset_version: null
  golden_dataset_path: null
  golden_dataset_sha256: null
controls: null
candidate:
  embedding:
    candidate_id: model-a
    provider: example
    model: example/model-a
    version: example-revision-001
    config: {}
retrieval: null
environment:
  source_revision: "0000000000000000000000000000000000000000"
  working_tree_dirty: false
  dirty_patch_path: null
  dirty_patch_sha256: null
  hardware:
    cpu: example-cpu
    accelerator: null
    memory_bytes: 8589934592
  runtime:
    os: example-os
    language: Python
    language_version: 3.x
    dependency_lock_path: requirements.lock
    dependency_lock_sha256: "0000000000000000000000000000000000000000000000000000000000000000"
evaluation: null
artifacts:
  result_path: evaluation/results/example-stage1-model-a.json
  result_sha256: null
metadata:
  created_at: "2026-01-01T00:00:00Z"
  deviations: []
```

## 12.2 Stage 2

Stage 2 example은 §4의 전체 schema example을 따른다. `<...>` placeholder를 실제 실행값으로 교체하고 모든 input/result hash를 검증해야 `COMPLETED` manifest로 유효하다.

---

# 13. Non-Goals

- 실제 P0/C0/S0 또는 embedding model 선정
- parser/chunking/search-store 구현
- metric 계산 또는 benchmark harness 구현
- Stage 2/3 result artifact field-level schema 정의
- Golden Dataset 또는 corpus manifest 수정
- difficulty/challenge score 정의·산출 또는 결과값 저장
- generation/prompt/LLM benchmark 확장
- reranker 선정·실행 계약·기대값 (HYBRID는 v0.2 §4.5.1, reranker의 기록 형식은 v0.3 §4.5.2에서 기록한다. 기대값은 benchmark protocol이 소유한다)

NFR-RE01의 Prompt Version과 Generation Model은 retrieval-only Stage 1~3에서는 N/A다. 이후 generation benchmark가 이 manifest를 재사용할지는 별도 결정한다.

---

# 14. Open Authoring Tasks

- [x] YAML schema 또는 validator 구현 — `scripts/run_manifest.py` (manifest-scoped / collection-scoped 분리, §11)
- [x] Stage 1/2/3 valid·invalid fixture 작성 — `tests/test_run_manifest.py`
- [x] pilot corpus evaluability dry-run으로 §8/RM8/RM9 검증 — dry-run 대신 실제 Stage 2/3 run의 evaluability 기록(`evaluation/manifests/`)으로 검증
- [x] Stage 1 result artifact 최소 contract 및 validator (§10.1)
- [ ] Stage 2/3 result artifact field-level contract 작성 여부 결정
- [ ] dependency snapshot이 없는 API-only run의 재현성 처리 확정
- [x] OQ1 difficulty/challenge ownership을 Non-Goals에 반영
- [x] v0.2: Phase 2 `P2_METHOD_COMPARISON` / `HYBRID` 기록 형식과 RM3/RM6/RM7 확장, v0.1 manifest 호환 (`tests/test_run_manifest.py`)
- [x] v0.3: `HYBRID_RERANK`(reranker) 기록 형식, `P2_FINAL_RETRIEVAL_COMPARISON` stage, method별 null 불변식, RM3/RM5/RM6/RM7 확장, v0.1·v0.2 manifest 호환 (`tests/test_run_manifest_v03.py`, `tests/test_phase2_final.py`)
