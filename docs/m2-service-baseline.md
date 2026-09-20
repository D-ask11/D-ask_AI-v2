# M2 Service Baseline — Provisional Status

```
Status: PROVISIONAL (M2-3, Document Indexing + Dense Retrieval)
```

작성일: 2026-09-20

---

# 1. 이 문서의 범위

이 문서는 **M2 application이 현재 어떤 구현을 baseline으로 사용하고 있는지**를 기록한다.

기술 채택을 결정하지 않는다. 각 축의 결정은 해당 ADR이 소유한다.

이 문서가 소유하지 않는 것:

```
embedding model 선정            ADR-001
parser / chunking 선정          ADR-002 (미작성)
search store 선정               ADR-003
benchmark protocol              retrieval-benchmark-plan.md
P0 / C0 / S0 실제 값(기록)      run-manifest-spec.md + run artifacts
corpus 멤버십/메타데이터        corpus-manifest-spec.md
golden ground truth             golden-dataset-spec.md
```

canonical owner가 있는 정의를 여기서 다시 쓰지 않는다. 아래 표는 **application이 무엇을 쓰고 있는지**에 대한 기록이지, 그 값의 정의나 결정이 아니다.

---

# 2. Provisional service baseline

`provisional`의 의미는 다음과 같다.

```
M2 application을 실행 가능하게 만들기 위한 가역적 구현 선택이다.
해당 ADR의 Accepted decision이 아니다.
ADR/benchmark 결과에 따라 adapter를 교체할 수 있어야 한다.
```

| 축 | M2 service baseline | 소유 ADR | ADR status |
|---|---|---|---|
| Parser | P0-compatible parser | ADR-002 | 미작성 |
| Chunking | C0-compatible chunker | ADR-002 | 미작성 |
| Embedding | Stage 2 leading candidate | ADR-001 | `Proposed` |
| Search store | S0-compatible exact search | ADR-003 | `Proposed` |

네 항목 모두 **Accepted가 아니다.** retrieval-benchmark-plan §5.1은 ADR이 Accepted되기 전에 고정한 P0/C0/S0가 benchmark 통제값이며 production 채택이 아님을 규정한다. 이 문서는 그 원칙을 application 층위에 그대로 적용한다.

## 2.1 Embedding

ADR-001 §5.1이 기록한 Stage 2 결과에서 `kakaocorp/kanana-nano-2.1b-embedding`이 leading candidate다. application은 이를 provisional baseline으로 사용한다.

```
model     kakaocorp/kanana-nano-2.1b-embedding
revision  32c1bcca1456e32614f23095f8489f2b2a6153f3
dimension 1792
```

Stage 1/2에서 frozen된 candidate-specific preprocessing(prefix, pooling, instruction masking, normalization, sequence budget)을 그대로 따른다. 모델 이름만 같고 preprocessing이 다른 구현은 Stage 2 evidence와 비교 불가능하며, §16 Representation Invariant를 조용히 깬다.

ADR-001은 `Proposed`이고 Stage 3 interaction check가 수행되지 않았다. 이 사용은 ADR-001의 Accepted decision이 아니며, Stage 3 / ADR 결과에 따라 교체된다. Stage 2의 나머지 두 후보도 frozen 설정으로 함께 기록되어 있어 교체가 설정 변경으로 끝난다.

### 2.1.1 Numerical equivalence tolerance (M2 결정)

Stage 2는 Python 3.10 / torch 2.9.1 / NumPy 2.2.6에서 실행되었고, service runtime은 Python 3.12 / torch 2.14.0 / NumPy 2.5.3이다. preprocessing이 같아도 runtime이 다르면 float32 결과가 달라질 수 있다. canonical 문서에 bit-identical 요구나 허용 오차가 정의되어 있지 않으므로 **M2가 다음을 잠정 결정한다.**

```
bit-identical           요구하지 않는다
max |component diff|    <= 1e-6      (float32 eps ~= 1.19e-7)
cosine(m1, production)  >= 1 - 1e-6
document ranking        완전 일치해야 한다
```

bit-identity를 요구하지 않는 이유는 두 torch/CUDA build 중 어느 쪽도 그것을 보장하지 않으며, retrieval과 무관한 이유로 실패하기 때문이다. 실제로 의미가 있는 성질은 **ranking 일치**다. Stage 2 evidence가 service로 전이되는 근거가 그것이다.

검증은 `tests_app/test_embedding_equivalence.py`가 frozen M1 adapter를 `.venv-stage1`에서 subprocess로 실행해 직접 비교한다 (`DASK_EMBEDDING_EQUIVALENCE=1`).

fixture는 **7개 문서 전체에서 문서당 2 chunk씩 층화 추출**한 14 chunk와 query 3개다. C0 payload의 앞부분을 그대로 자르면 (C0가 `document_id` 순으로 정렬되므로) 단일 문서만 뽑히고, 단일 문서로는 document aggregation·dedup·tie-break를 전혀 검증할 수 없다.

동일 pinned revision, 동일 device(CUDA)에서 실측한 값:

| 대상 | n | max \|diff\| | min cosine | ranking |
|---|---|---|---|---|
| document vector | 14 | 7.451e-08 | 0.999999996627 | 일치 |
| query vector | 3 | 8.941e-08 | 0.999999998335 | 일치 |

관측값은 float32 eps(1.192e-07) 수준이며 위 임계보다 한 자릿수 이상 안쪽이다. 따라서 임계값은 관측에 맞춘 것이 아니라 regression guard다.

ranking 비교는 raw chunk dot-product 정렬이 아니라 **실제 production search path**(`InMemoryExactSearchIndex`)를 통과시켜 document max aggregation, dedup, `document_id` tie-break를 모두 거친 결과를 비교한다. 대표 chunk까지 일치해야 한다.

이 sample에는 `academic-calendar` shared chunk가 포함되어 있어 document score **exact tie**가 실제로 발생한다 (관측된 최소 document-score 간격 = 0.0). 즉 비교가 tie-break 경로를 우회하지 않고 통과한다.

두 assertion의 역할은 다르며 서로를 대체하지 않는다.

```
component tolerance   조밀한 수치 guard   (1e-6 perturbation에서 깨진다)
ranking identity      의미 guard          (component가 모두 통과해도 near-tie는 뒤집힐 수 있다)
```

다만 ranking identity 단독으로는 느슨하다 — 이 문서 집합에서 순서가 바뀌려면 random perturbation이 대략 5e-2에 이르러야 한다. 그래서 tolerance 대신이 아니라 tolerance와 **함께** 검사한다.

## 2.2 Parser / Chunking

P0/C0의 observable behavior를 재현한다. M1 구현(`scripts/`)은 수정·이동·import하지 않으며, application은 독립 구현을 갖고 characterization test로 동치를 유지한다.

지원 형식은 P0와 동일하게 `PDF`/`HWP`다. `HTML`/`HWPX`는 corpus source enum(corpus-manifest-spec)에는 존재하지만 이 baseline parser가 추출하지 못한다. corpus 멤버십과 parser 지원은 별개다(AGENTS.md §6).

chunk size 800 / overlap 0은 application config에 노출하지 않는다. C0의 `chunk_id`가 boundary와 ordinal identity의 해시이므로, chunk size를 설정으로 바꾸면 기존 index와 모든 M1 비교가 조용히 무효화된다. 이 값은 ADR-002가 결정할 때 이동한다.

## 2.3 Search store

S0의 observable behavior를 재현한다.

```
in-memory / NumPy / exhaustive exact cosine
document_score(d) = max(chunk_score(c))
document dedup
exact tie → document_id Unicode lexical ascending
metadata filtering 없음
```

ADR-003 §6의 option O4(in-memory exact, null hypothesis)에 해당한다. ADR-003 §7은 미정이며, 이 구현은 §5 핵심 질문("전용 Vector DB가 필요한가, pgvector면 되는가")에 대한 답이 아니다.

### 2.3.1 Representative chunk 선택 (M2 결정)

retrieval-benchmark-plan §3.1.1은 **document ranking까지만** 소유한다. benchmark metric은 `document_id` 집합을 소비하므로 "이 document를 대표하는 chunk가 무엇인가"라는 질문 자체가 생기지 않는다.

그러나 F-006은 모든 retrieval 결과에 chunk 식별 정보와 chunk content를 요구한다. 따라서 application은 반드시 선택해야 하고, 이는 benchmark plan이 소유하지 않는 결정이다. **M2가 잠정 결정한다.**

```
document를 대표하는 evidence
= 그 document의 score를 만든 chunk (= 최고점 chunk)

최고점이 여러 chunk에서 동률이면
= chunk_id Unicode lexical ascending 중 최소
```

두 번째 규칙은 S0가 chunk를 `chunk_id` lexical 순서로 스캔하며 첫 번째 최대값을 유지하는 동작과 같다. 즉 새 규칙을 만든 것이 아니라 S0의 스캔 순서를 결과 선택에 그대로 노출한 것이다.

불변식: 반환된 `retrieval_score`, `chunk_id`, `content`, `SourceLocation`은 **항상 같은 하나의 chunk**를 가리킨다. score는 A chunk에서, content는 B chunk에서 오는 일이 없어야 한다.

### 2.3.2 Index readiness (M2 결정)

benchmark run은 corpus가 완전히 적재된 뒤 첫 query가 실행된다. service process는 빈 상태로 시작하고 index가 재시작을 넘어 살아남지 않는다. 따라서 아무 처리도 하지 않으면 "아직 적재되지 않음"과 "corpus에 정말 근거가 없음"이 **둘 다 empty retrieval로 관측**된다. 이는 System Failure를 domain result로 바꾸는 것이고 §31이 금지한다.

```
index 생성 직후          not ready → search는 System Failure (SEARCH_STORE)
mark_ready() 호출 이후   ready
ready + 0 entries        정상 empty retrieval
```

`index()`는 ready로 만들지 않는다. 문서 하나를 색인한 것이 corpus 적재 완료를 뜻하지 않으며, 빈 corpus도 정당한 ready 상태이기 때문이다. `build_stack()`은 adapter만 조립하므로 not ready 상태의 index를 돌려준다. 적재를 끝낸 caller가 `mark_ready()`를 호출한다.

### 2.3.3 반복 문서 등록 정책 (NFR-D02)

NFR-D02는 동일 문서 반복 등록에 대한 처리 정책이 **정의되어 있을 것**을 요구하고, Phase 1은 문서 version 자동 관리를 제외한다.

```
이미 색인된 document_id의 재등록 → 거부 (System Failure, SEARCH_STORE)
```

즉 이 baseline은 중복을 **방지**한다. replace/versioned-append는 원자성과 version 의미를 요구하므로 Phase 1 범위 밖이며 ADR-003 결정으로 미룬다. `index()`는 원자적이다 — batch 전체가 반영되거나 아무것도 반영되지 않으며, 거부된 batch는 이전 세대를 그대로 둔다.

### 2.3.4 동시성 (NFR-P03)

NFR-P03은 단일 사용자 전제 설계를 금지한다. entries와 vector matrix는 하나의 immutable snapshot에 담겨 단일 대입으로 교체되므로, 동시 reader는 이전 세대 전체 또는 다음 세대 전체만 관측한다. writer는 lock으로 직렬화된다.

---

# 3. Service `top_k`

F-006은 `top_k` 값을 Open Decision으로 두고, canonical 문서에 service 값이 없다.

benchmark의 `K = {1, 3, 5}`는 retrieval-benchmark-plan §3.1이 소유하는 **protocol 값**이며 production default로 자동 승계하지 않는다. 두 값은 ownership이 다르다.

application의 처리:

```
A. 호출자가 요청 단위로 top_k를 전달할 수 있다.
B. 전달하지 않으면 application config의 provisional default를 쓴다.
```

provisional default는 `5`다. 근거는 Stage 2 관측(ADR-001 §5.1)에서 K=5일 때 모든 evaluable Golden item이 세 후보 전부에서 충족되었고 지표가 포화했다는 점이다. 즉 repository가 evidence를 가진 범위 중 가장 넓은 지점이다. 이는 application의 잠정 선택이며 benchmark K를 production 값으로 만들지 않는다. F-009 Evidence Sufficiency(M2-4)가 결정되면 재검토 대상이다.

---

# 4. Failure boundary

System-Architecture §31을 따른다.

```
parsing 실패 / timeout   System Failure (component = PARSER)
tokenizer / 추론 실패     System Failure (component = EXTERNAL_PROVIDER)
embedding port 계약 위반  System Failure (component = EXTERNAL_PROVIDER)
search store 실패        System Failure (component = SEARCH_STORE)
index not ready          System Failure (component = SEARCH_STORE)
잘못된 top_k             RequestError (경계에서 거부)
ready + 검색 결과 없음    정상 RetrievalResult (evidence 없음)
```

adapter 경계를 넘어 raw `torch` / `transformers` / tokenizer 예외가 새지 않는다. 새면 §32 failure attribution이 어느 component가 실패했는지 말할 수 없게 된다.

## 4.1 Timeout (NFR-R02)

```
parser subprocess        bounded (설정값, 기본 120s) → PARSER_TIMEOUT
embedding snapshot 해석   Hub client의 network timeout에 의해 bounded
embedding forward pass   in-process로 bound 불가 (아래 참조)
```

timeout 값 자체는 NFR-R02가 benchmark 이후로 미루므로, 기본값은 측정된 budget이 아니라 "무한 대기를 막는 상한"이다. 값은 **finite positive**만 허용한다 — `None`과 infinity는 무한 대기를 만들고, NaN/infinity는 `subprocess.run`에 도달해 변환 실패(ValueError/OverflowError)로 터지기 때문이다. 즉 unbounded wait를 설정할 방법이 존재하지 않는다. `PARSER_TIMEOUT`은 P0에 없는 코드다 — P0는 기다리는 호출자가 없는 batch이기 때문이다. 별도 코드로 둔 이유는 "hang한 도구"와 "실행 후 실패한 도구"를 구분하기 위해서다.

단일 forward pass는 호출 스레드에서 취소할 수 없다. torch가 취소 수단을 제공하지 않는다. adapter는 bound할 수 있는 것(`max_length`를 통한 입력 크기)만 bound하고, bound할 수 없는 것을 bound한 척하지 않는다. wall-clock 강제는 process/request 수준 cancellation이 필요하고 Phase 1에 owner가 없다. §5 known limitation으로 기록한다.

**empty retrieval은 `INSUFFICIENT_EVIDENCE` 판정이 아니다.** 둘의 관계는 F-009가 소유하는 미결정 사항이고, M2-3은 Evidence Sufficiency 알고리즘을 구현하지 않는다.

---

# 5. Known limitations

- **Index는 프로세스 메모리에만 존재한다.** 재시작하면 사라지고 문서를 다시 indexing한 뒤 `mark_ready()`를 다시 호출해야 한다. persistence는 ADR-003 결정 영역이므로 여기서 임의로 도입하지 않는다. readiness gate 덕분에 재시작 직후 검색은 빈 결과가 아니라 System Failure로 관측된다.
- **Embedding forward pass에 wall-clock timeout이 없다.** torch가 in-process cancellation을 제공하지 않는다 (§4.1).
- **Embedding vector는 Stage 2와 bit-identical하지 않다.** runtime이 다르기 때문이며, 실측 차이는 float32 1 ULP 수준이고 ranking은 일치한다 (§2.1.1).
- **Embedding은 batch-one으로 수행한다.** Stage 1/2가 한 번에 한 텍스트씩 인코딩했고, padding batch는 pooling 산술을 바꾼다. indexing throughput을 비용으로 지불하고 비교 가능성을 얻는다.
- **`academic-calendar-2026-0409` / `-0618`의 shared chunk.** 19 chunk 중 16개가 byte-identical이라 exact document-score tie가 발생하고, tie-break는 `document_id` lexical ascending이다(ADR-001 §5.1, retrieval-benchmark-plan §3.1.1). 이 규칙은 결정적이지만 의미적으로 중립적이지 않다 — 오래된 revision이 먼저 온다. M2-3은 이 동작을 **수정하지 않고 regression test로 고정**한다. 바꾸려면 owner 문서의 결정이 필요하다.
- **HWP physical page가 없다.** P0의 ParaText stream에는 물리 페이지가 관측되지 않으므로 HWP chunk의 location은 `BodyText/Section{n}`이다. 페이지를 추정해 넣지 않는다.
- **`HTML` / `HWPX` 문서는 indexing할 수 없다.** parser baseline이 지원하지 않는다. corpus에서 제거되는 것이 아니라 이 경로에서 색인되지 않을 뿐이다.

---

# 6. 이 slice에 없는 것

```
Generation / prompt / LLM provider        M2-4
Evidence Sufficiency 알고리즘             M2-4 (F-009)
external Citation API schema              미확정 (§26)
Conversation CRUD / message persistence   후속
Relational Database                       Open Decision (§42)
HTTP Document API / POST /chat            후속
Hybrid / BM25 / RRF / Reranker / ANN      Phase 2 이후
Local LLM Serving                         Phase 3
```

---

# 7. Revisit Triggers

```
T1. ADR-001이 Accepted되어 embedding이 확정됨
T2. ADR-002가 작성되어 parser/chunking이 확정됨
T3. ADR-003이 Accepted되어 search store가 확정됨
T4. F-009 Evidence Sufficiency 결정으로 top_k 요구가 바뀜
T5. corpus 규모가 in-memory exact search 가정을 깸
```

각 trigger가 발생하면 해당 행은 provisional에서 벗어나며, 이 문서의 표를 갱신하거나 해당 ADR로 이관한다.
