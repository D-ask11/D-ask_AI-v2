# M2 Service Baseline — Provisional Status

```
Status: PROVISIONAL (M2-5, API Layer)
```

작성일: 2026-09-20
갱신일: 2026-09-24 (M2 Conversation 완성 — Context 선택 §2.9, prompt §2.6, Conversation 목록/삭제)
갱신일: 2026-09-29 (FE 정렬 — AssistantResult 저장 §2.8.1, Message 목록 / title / excerpt, §5 / §6)
갱신일: 2026-09-29 (NFR-R03 — Chat logical turn §2.8.2, snapshot deep immutability §2.8.1)

---

# 1. 이 문서의 범위

이 문서는 **M2 application이 현재 어떤 구현을 baseline으로 사용하고 있는지**를 기록한다.

기술 채택을 결정하지 않는다. 각 축의 결정은 해당 ADR이 소유한다.

이 문서가 소유하지 않는 것:

```
embedding model 선정            ADR-001
parser / chunking 선정          ADR-002
search store 선정               ADR-003
benchmark protocol              retrieval-benchmark-plan.md
P0 / C0 / S0 실제 값(기록)      run-manifest-spec.md + run artifacts
corpus 멤버십/메타데이터        corpus-manifest-spec.md
golden ground truth             golden-dataset-spec.md
external API 계약               api-specification.md
relational database 선정        Relational Database ADR (미작성)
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
| Parser | P0-compatible parser | ADR-002 | `Proposed` |
| Chunking | C0-compatible chunker | ADR-002 | `Accepted` (C0) |
| Embedding | kanana-nano-2.1b-embedding (ADR-001 §6 Decision) | ADR-001 | `Accepted` (2026-09-26) |
| Search store | S0-compatible exact search | ADR-003 | `Proposed` |
| Evidence Sufficiency | retrieval presence 판정 | F-009 ADR | 미작성 |
| Generation provider/model | **선택하지 않음.** OpenAI adapter만 구현되어 있고, 기본 composition은 provider를 선택하지 않는다 | LLM Provider ADR | 미작성 |
| Conversation store | in-process dict (§2.8) | Relational Database ADR | 미작성 |
| Conversation context N | 최근 1 completed exchange (§2.9) | System-Architecture §42.2 (전략만) | 결정됨 (전략) |
| Phase 2 sparse / fusion | BM25 (§2.12), RRF k=60, `candidate_depth` 20 (§2.13) | Phase 2 benchmark (M4-4) | provisional |
| Phase 2 reranker | `BAAI/bge-reranker-v2-m3` @ `953dc6f6…` (§2.15). `HYBRID_RERANK`에서만 사용. production default가 아닌 available mode | Phase 2 benchmark (M4-7) | provisional |
| Production retrieval default | `DENSE` (`Settings.retrieval_mode`). `HYBRID` / `HYBRID_RERANK`는 `DASK_RETRIEVAL_MODE`로 명시 선택하는 available mode. pilot corpus · Golden v1 · frozen protocol 범위의 결정 | ADR-004 (M4-8) | `Accepted` (2026-10-02) |
| Browser CORS | 배포 설정. 미설정 = CORS 비활성 (§2.14) | 해당 없음 (runtime configuration) | 결정됨 (정책) |

앞의 네 항목 중 Parser와 Search store는 **Accepted가 아니다.** Chunking은 ADR-002 §4가 C0를 채택했고, Embedding은 ADR-001이 Kanana를 채택했다(2026-09-26). 두 항목 모두 이 baseline이 그대로 채택값이다. retrieval-benchmark-plan §5.1은 ADR이 Accepted되기 전에 고정한 P0/C0/S0가 benchmark 통제값이며 production 채택이 아님을 규정한다. 이 문서는 그 원칙을 application 층위에 그대로 적용한다.

## 2.1 Embedding

ADR-001 §5.1이 기록한 Stage 2 결과에서 `kakaocorp/kanana-nano-2.1b-embedding`이 leading candidate였고, ADR-001 §6이 이를 Phase 1 embedding으로 채택했다(`Accepted`, 2026-09-26). application은 이 채택값을 사용한다.

```
model     kakaocorp/kanana-nano-2.1b-embedding
revision  32c1bcca1456e32614f23095f8489f2b2a6153f3
dimension 1792
```

Stage 1/2에서 frozen된 candidate-specific preprocessing(prefix, pooling, instruction masking, normalization, sequence budget)을 그대로 따른다. 모델 이름만 같고 preprocessing이 다른 구현은 Stage 2 evidence와 비교 불가능하며, §16 Representation Invariant를 조용히 깬다.

Stage 3 interaction check는 완료되었다(ADR-001 §5.2). ADR-001 §6은 그 결과에 근거해 이 모델을 embedding Decision으로 기록했고 근거 pair는 (Kanana, C0)다. chunking C0는 ADR-002 §4에서 `Accepted`이고 parser P0는 ADR-002에서 `Proposed`다(위 표). ADR-001은 2026-09-26에 `Accepted`되었다(ADR-001 §6.2, §6.3). 범위는 Golden v1 / pilot corpus / RTX 4090 reference profile이다. 이 service baseline은 그 Decision과 같은 model과 revision(`32c1bcca…`)을 쓰므로 §7 T1 발화로 바뀌는 것은 없다. Decision이 바뀌면 다시 검토한다. Stage 2의 나머지 두 후보도 frozen 설정으로 함께 기록되어 있어 교체가 설정 변경으로 끝난다.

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

`P0CompatibleParser`의 지원 형식은 P0와 동일하게 `PDF`/`HWP`다(변경 없음). 운영 `build_parser`는 여기에 별도의 `HwpxParser`와 `TxtParser`를 `CompositeDocumentParser`로 묶어 `HWPX`와 `TXT`도 읽는다([ADR-012](adr/ADR-012-hwpx-parser.md), [ADR-013](adr/ADR-013-txt-source-type-and-parser.md)). `HTML`은 corpus source enum(corpus-manifest-spec)에는 존재하지만 어떤 parser도 추출하지 못한다. corpus 멤버십과 parser 지원은 별개다(AGENTS.md §6).

TXT(UTF-8 평문, 게시글·정적 웹페이지 본문 snapshot)도 새 동작이다. 전체 텍스트가 `section` 하나이고 같은 C0 청킹(800/0)을 쓰며, 표는 재구성하지 않고, 페이지는 `null`이다([ADR-013](adr/ADR-013-txt-source-type-and-parser.md)).

HWPX는 P0의 재현이 아니라 새 동작이다. 섹션(`Contents/section{n}.xml`)을 경계로 같은 C0 청킹(800/0)을 쓰고, 표는 재구성하지 않으며, 페이지는 `null`이다. 이전 판의 "HWPX는 이 baseline parser가 추출하지 못한다"는 ADR-012로 바뀌었다.

chunk size 800 / overlap 0은 application config에 노출하지 않는다. C0의 `chunk_id`가 boundary와 ordinal identity의 해시이므로, chunk size를 설정으로 바꾸면 기존 index와 모든 M1 비교가 조용히 무효화된다. ADR-002 §4가 C0(800 / 0)를 채택했으므로 이 값은 바뀌지 않는다.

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

readiness flag는 index가 아니라 index의 `PublicationCell`에 있다(M4-3). 단독 dense index는 전용 cell을 가지므로 동작이 이전과 같다. HYBRID cell에서는 dense·sparse가 같은 flag 하나를 보고, `mark_ready()`는 대입 1회로 두 leg를 함께 ready로 만든다(§2.13).

`index()`는 ready로 만들지 않는다. 문서 하나를 색인한 것이 corpus 적재 완료를 뜻하지 않으며, 빈 corpus도 정당한 ready 상태이기 때문이다. `build_stack()`은 adapter만 조립하므로 not ready 상태의 index를 돌려준다. 적재를 끝낸 caller가 `mark_ready()`를 호출한다. service runtime에서 그 caller는 `build_chat_runtime`이다 — corpus가 설정되어 있으면 `composition_root.bootstrap.bootstrap_index`가, 설정되어 있지 않으면 적재할 것이 없으므로 runtime이 직접 호출한다(§2.10).

### 2.3.3 반복 문서 등록 정책 (NFR-D02)

NFR-D02는 동일 문서 반복 등록에 대한 처리 정책이 **정의되어 있을 것**을 요구하고, Phase 1은 문서 version 자동 관리를 제외한다.

```
이미 색인된 document_id의 재등록 → 거부 (System Failure, SEARCH_STORE)
```

즉 이 baseline은 중복을 **방지**한다. replace/versioned-append는 원자성과 version 의미를 요구하므로 Phase 1 범위 밖이며 ADR-003 결정으로 미룬다. `index()`는 원자적이다 — batch 전체가 반영되거나 아무것도 반영되지 않으며, 거부된 batch는 이전 세대를 그대로 둔다.

### 2.3.4 동시성 (NFR-P03)

NFR-P03은 단일 사용자 전제 설계를 금지한다. entries와 vector matrix는 하나의 immutable snapshot에 담겨 `PublicationCell`(`dask.infrastructure.publication`)을 통해 단일 대입으로 교체되므로, 동시 reader는 이전 세대 전체 또는 다음 세대 전체만 관측한다. reader는 lock을 잡지 않는다. writer는 `PublicationCell.transaction`으로만 쓰며 cell이 lock을 소유한다(외부에 lock이나 transaction 밖 publish가 없다). cell은 기본적으로 index 전용(standalone)이며, runtime에서는 document registry가 같은 cell에 결합(coupled)된다(§2.11).

## 2.4 Runtime Evidence Sufficiency (M2-4 결정)

F-009는 판정 알고리즘과 threshold를 **Open Decision**으로 두고 ADR + Evaluation 결과로 결정한다고 규정한다. M2-4는 그 결정을 닫지 않는다. 대신 **가장 좁은 잠정 기준**을 port 뒤에 구현한다.

```
retrieval 결과 있음  → SUFFICIENT   (reason = EVIDENCE_PRESENT)
retrieval 결과 없음  → INSUFFICIENT (reason = EMPTY_RETRIEVAL)
confidence           기록하지 않는다 (null)
```

이것은 F-006이 F-009로 넘긴 질문("빈 결과를 자동으로 insufficient로 볼 것인가")에만 답하며, 그 외에는 아무것도 결정하지 않는다.

**score threshold를 쓰지 않는 이유.** threshold에는 숫자가 필요하고, repository에는 그 숫자의 근거가 없다. retrieval-benchmark-plan §4와 ADR-001 §5.1은 raw similarity score를 **후보 간 비교하지 않는다**고 규정하며, 이 문서 §2.1은 embedding 후보 교체가 설정 변경으로 끝나야 한다고 요구한다. threshold를 application logic에 넣으면 후보를 교체할 때 판정 기준이 조용히 달라진다 — §16 Representation Invariant가 막으려는 실패와 같은 종류다. 측정되지 않은 상수를 만드는 대신 정직한 하한을 쓴다.

**LLM judge를 쓰지 않는 이유.** §29가 분리한 판정 단계 안에 generation이 들어가고, 판정이 비결정적이 되며, provider 장애가 판정 단계 실패로 기록되어 §32 failure attribution이 흐려진다.

**Golden `sufficient()`와의 차이.** golden-dataset-spec §5의 `sufficient(item, retrieved_document_ids)`는 annotated `evidence_groups` ground truth를 소비하는 **offline** predicate다. runtime 판정은 `RetrievalResult` 하나만 본다. runtime이 ground truth를 읽으면 benchmark가 자기 자신을 측정하게 된다. 정적 검사는 `tests_app/test_module_boundaries.py`가 담당한다.

**알려진 비용.** 무관한 chunk가 top_k에 들어오면 `SUFFICIENT`가 된다(false positive). 이는 threshold를 발명하지 않기 위해 의도적으로 지불하는 비용이며, 답변이 근거를 넘지 않도록 막는 책임은 grounded prompt에 있다. 이 trade-off의 실제 크기는 F-012 Generation Evaluation이 측정한다.

## 2.5 Generation provider / model — **결정하지 않음**

§42는 LLM Provider를 `Requirement → Candidates → Trade-off → Benchmark/PoC → Decision → ADR` 절차를 따르는 Open Decision으로 두고, NFR §15도 `LLM Provider / Model`을 ADR로 미룬다. 이 repository에는 어떤 provider나 model에 대한 후보 비교 근거가 없다. 따라서 **provider와 model을 고르지 않는다.**

이 문서는 application이 무엇을 쓰고 있는지 기록할 뿐이며(§1), 소유자 없는 선택을 여기에 적는 것으로 selection ownership을 만들 수 없다.

application이 실제로 하는 것:

```
LLMPort                        §18 계약. 유일한 generation 경계
OpenAIResponsesLLM             구현된 유일한 adapter (infrastructure/llm/openai_responses.py)
build_openai_llm(settings)     provider 이름이 붙은 factory
build_stack(llm=...)           호출자가 LLMPort를 명시적으로 주입한다
build_stack(llm 없음)          generation = None, pipeline = None
create_app()                   기본 composition. provider 없음 → /chat은 System Failure (LLM)
create_openai_app()            provider 이름이 붙은 app factory. 이 entrypoint를 실행하는 것이
                               곧 배포의 OpenAI 선택이다 (§2.10)
DASK_GENERATION_MODEL          기본값 없음. 미설정 = 미결정 → factory가 거부
```

**"구현이 하나"와 "결정되었다"는 다르다.** adapter가 하나뿐인 것은 이 repository 코드에 대한 사실이고, provider 결정은 여전히 존재하지 않는 ADR의 몫이다. 둘을 갈라놓는 장치가 셋 있다.

```
build_stack이 provider를 고르지 않는다        → 주입 없으면 pipeline = None
중립적 build_llm이 없다                      → 호출부가 provider 이름을 쓴다
provider 이름 setting이 없다                  → config 값으로 고를 수 없다
```

중립적인 `build_llm`을 두면 그것이 곧 "the provider"로 읽히고, provider setting을 두면 registry가 생략으로 고를 수 있다. 둘 다 두지 않는다.

`generation_model`에 기본값이 없는 이유는 NFR-M02가 이 field에 부여한 책임이 **교체 가능성**이지 값의 선택이 아니기 때문이다. 모델 요구 검사(`_require_generation_model`)를 factory 밖에 분리해 두었으므로, 나중에 후보가 추가되어도 특정 provider가 자기만의 fallback model을 가질 수 없다.

**Anthropic adapter는 제거되었다.** 사용하지 않기로 했기 때문이며, 어떤 비교 근거나 평가 결과에 따른 탈락이 아니다. 따라서 이 제거는 OpenAI를 선정한 것이 아니고 Anthropic을 기각한 것도 아니다 — 구현 가용성만 바뀌었다.

PRD Phase 3이 "외부 LLM API에 의존하던 생성 계층"의 이전을 목표로 하므로 **외부 API를 쓰는 형태 자체**는 canonical architecture와 일치한다. 그 형태와 "어느 provider·어느 model인가"는 별개이며, 후자만 미결정이다. Local LLM Serving은 Phase 3(M3)이 소유한다.

### 2.5.1 Port capability는 provider 기능에 맞추지 않는다

adapter는 `LLMPort`의 capability만 쓴다: prompt 문자열 하나 → 완성 텍스트 하나.

특히 **OpenAI Responses API의 JSON-schema structured output(`text.format`)을 의도적으로 쓰지 않는다.**

```
§18       LLMPort를 "prompt → text"에 고정하고 structured_output 확장을 금지한다
소유권     출력 envelope({answer, evidence_ids})는 dask.ai.generation.parsing이 소유한다.
          provider 요청 형식에 schema를 다시 쓰면 하나의 계약이 두 layer로 갈라져
          조용히 어긋날 수 있다
Phase 3   PRD Phase 3은 생성 계층을 local open-source model로 옮기고, 그 구현도
          같은 port를 만족해야 한다. hosted provider의 schema 강제에 의존하면
          그때 port를 만족시킬 수 없게 되고, 그 순간까지 "모델이 envelope를
          실제로 얼마나 지키는가"가 가려진다
```

가정하지 않고 측정했다: prompt로 envelope를 요청하고 application에서 검증하는 구성으로, 실제 pilot corpus 위에서 **3379자 prompt(PDF 추출 한국어 2400자 포함)에 대해 code fence 없는 bare JSON**이 반환되었다(§2.5.4). 나중에 structured output을 채택하는 것은 가능하며, 그때 adapter가 요청하는 내용의 변경으로 이 절에 기록한다.

관측된 SDK 동작 하나: OpenAI client는 credential 유무를 **생성 시점에** 검증하므로 key가 없으면 `build_openai_llm`에서 `SystemFailure(LLM)`으로 실패한다(첫 요청이 아니라 build 시점). fail-closed이며 시점만 이르다.

### 2.5.2 요청 구성과 credential

adapter의 module docstring이 요청 구성을 소유한다. `instructions`·sampling·structured output·streaming·tools·retry를 쓰지 않으며, retry 부재는 NFR-R02 대기 상한을 `timeout × (n+1)`로 늘리지 않기 위해서다. 추가로 `store=False`를 보낸다 — prompt가 학교 문서 내용을 담고 있고, provider 측 보관을 허용한 canonical 문서가 없다.

**credential.** API key는 `Settings` 필드가 아니며 application code를 통과하지 않는다. provider SDK가 `OPENAI_API_KEY`에서 직접 읽는다. NFR-S04는 secret을 실행 환경에 두도록 요구하고, config 객체에 넣으면 repr·log record·traceback frame에 나타날 수 있다(NFR-S05). adapter가 올리는 오류 메시지에는 provider 응답 본문을 넣지 않는다 — 요청 내용이나 key가 그대로 echo될 수 있다.

**이 항목을 닫으려면** 후보 비교와 근거가 필요하다. 그 전까지 generation을 실행하려는 배포는 `DASK_GENERATION_MODEL`을 명시하고 `LLMPort`를 주입해야 하며, 그 선택은 배포의 선택으로 남는다.

### 2.5.3 Provider SDK는 provider 이름이 붙은 optional extra다

```
generation-openai      openai SDK
```

`generation`이라는 중립적 이름을 쓰지 않는다. 후보가 추가되면 별도 extra가 되고, 배포가 어느 extra를 설치하는지도 그 배포가 무엇을 실행하는지 표명하는 방식의 일부다. 기본 `uv sync`는 provider SDK를 설치하지 않으며, 그 상태에서 전체 test suite가 통과한다.

### 2.5.4 실행된 real-provider smoke (관측 기록, 결정 아님)

```
일자        2026-09-21
provider   OpenAI (Responses API, openai 2.54.0)
model      gpt-5.4-nano      ← 이 smoke 실행에서 사용한 model일 뿐이다
결과        generation-only 2 passed / 전체 E2E 3 passed
E2E 범위    pilot corpus 7문서·159 chunk → kanana-nano-2.1b(cuda) → dense search
           → EvidenceDecision → grounded-ko-v1 prompt(3379자) → OpenAI
           → validated answer → Citation 3건(실제 chunk_id·page·span 역추적)
출력 형식    bare JSON, code fence 없음
provider 예외 없음
```

**`gpt-5.4-nano`는 baseline model도, 추천도, 최종 generation model도 아니다.** 이 실행에서 사용한 model이라는 기록이며, 코드·config의 default가 아니다(default는 존재하지 않는다).

관측된 품질 이슈 2건은 이 절의 범위가 아니라 F-012 Generation Evaluation의 소유다. 기록만 남긴다.

```
1. "1학기 2026.03.01~08.17" 범위에서 개학일 = 3월 1일을 단정했다 (해석적 도약)
2. 인용 3건이 같은 학사일정의 서로 다른 개정판인데, 답변은 버전 차이를 언급하지
   않고 공동 근거처럼 제시했다. prompt에 supersession 개념이 없다
```

## 2.6 Grounded prompt (M2-4)

```
prompt version  grounded-ko-v2
소유 위치        src/dask/ai/generation/prompt.py
```

**v1 → v2 (2026-09-24).** `[질문]` 다음 줄이 원문 질문 텍스트가 아니라 JSON 한 줄 `{"original_query": ..., "contextualized_query": ...}`이 된다. `contextualized_query`는 §34 Case B에서만 값이 있고 Case A / C에서는 `null`이다. 두 값 모두 신뢰할 수 없는 입력(사용자 입력, 그리고 사용자 입력에서 파생된 모델 출력)이므로 `dask.ai.prompt_data.to_prompt_json`으로 직렬화한다 — quote·backslash·제어문자와 모든 Unicode 줄바꿈(U+0085 / U+2028 / U+2029 포함)이 escape되어, 값이 prompt에 새 줄을 만들 수 없고 따라서 `[근거]` 같은 section이나 `<<<EVIDENCE` 구분자를 위조할 수 없다. 지시문 7번이 두 field의 의미를 정한다. evidence block의 형식은 v1과 같다. 이전 대화의 원문 Turn은 generation prompt에 들어가지 않는다(System-Architecture §42.2). §2.5.4의 real-provider smoke 기록은 v1으로 수행된 과거 관측이다.

prompt version은 **설정값이 아니다.** C0의 chunk size와 같은 이유다 — 고정된 텍스트의 identity이므로, 설정으로 바꿀 수 있으면 두 process가 같은 version을 주장하면서 다른 텍스트를 보낼 수 있다.

prompt는 instruction / question / evidence block을 명시적으로 분리하고, 각 evidence block은 `evidence_id`와 실제 위치만 노출한다. PDF는 관측된 물리 페이지, HWP는 `BodyText/Section{n}`이며 HWP 페이지는 만들지 않는다(§24). 조사되지 않은 형식의 location은 label 없이 출력한다.

**retrieval score는 모델에게 노출하지 않는다.** raw score는 후보 간 비교 불가(retrieval-benchmark-plan §4)이므로 읽는 쪽에 고정된 의미가 없고, 노출하면 prompt 텍스트가 잠정 embedding 후보에 의존하게 되어 prompt version identity가 깨진다. score 기반 판단은 §29가 분리한 Evidence Sufficiency 단계의 몫이다.

**prompt injection.** evidence는 corpus 내용, 즉 신뢰할 수 없는 입력이다. instruction이 evidence보다 먼저 오고, evidence는 데이터이며 지시문이 아님을 명시한다. 이는 완화이며 안전 증명이 아니다(PRD 보안 절).

## 2.7 Internal citation 전략 (M2-4)

```
LLM 출력   {"answer": "...", "evidence_ids": ["ev-001", ...]}
application  evidence_id 검증 → Citation(evidence_id) 생성
```

LLM은 **citation 문자열을 쓰지 않는다.** §25의 internal Citation은 `evidence_id`만 담으므로, 모델이 고르는 것은 identity이고 Citation을 만드는 것은 application이다. 그래서 "존재하지 않는 출처를 만들지 않는다"가 prompt에 대한 기대가 아니라 코드의 성질이 된다.

검증 규칙:

```
JSON이 아님 / object 아님 / answer 없음     → System Failure (LLM)
prompt에 없던 evidence_id                  → System Failure (LLM)
빈 evidence_ids / evidence_ids 키 누락      → System Failure (LLM)  ← fail-closed
중복 evidence_id                           → 축약 (실재하는 근거의 중복은 위조가 아니다)
citation 순서                              → retrieval 순서 (모델의 나열 순서가 아니다)
```

이 순서가 외부 citation의 presentation order가 된다(`api-specification.md` §6.1). retrieval 순서는 dense · HYBRID 모두 exact tie를 `document_id` / `chunk_id` 사전순으로 깨므로 한 응답 안에서 결정적이며, 저장된 `AssistantResult`(§2.8.1)에 그대로 고정된다.

없는 `evidence_id`를 **조용히 버리지 않는다.** 버리면 답변이 말하는 근거와 citation이 어긋난 채 정상 응답으로 통과한다.

### 2.7.1 Zero-citation grounded answer — 결정됨 (2026-09-23, T9 부분 발화)

`GROUNDED_ANSWER`의 최소 citation 개수는 **System-Architecture §30이 확정했다.**

```
GROUNDED_ANSWER        citations >= 1
INSUFFICIENT_EVIDENCE  citations = 0
```

M2-4가 fail-closed로 거부하던 동작은 그대로지만, 성격이 바뀌었다. **미결정 사항에 대한 유보가 아니라 결정된 규칙의 구현이다.** 이전 상태의 근거는 다음과 같았고, 지금은 §30이 그 공백을 메웠다.

```
§30            (이전) citations[] 라고만 정의하며 최소 개수를 말하지 않았다
UC-001 단계 7   "답변과 함께 답변의 근거가 된 출처 정보를 제공한다"
§33 sequence   GROUNDED_ANSWER + Citation
F-007 AC       답변과 사용 근거를 연결할 수 있어야 한다 (cardinality 없음)
```

외부 API에서도 같은 invariant가 관측된다(`api-specification.md` §5.1). API Response Mapper는 이 규칙을 **다시 판정하지 않는다** — §30이 owner이고 generation이 이미 fail-closed다. 저장되는 사본인 `AssistantResult`(§2.8.1)가 같은 cardinality를 검사한다. 실행보다 오래 남아 history로 다시 읽히는 값이기 때문이며, 규칙의 두 번째 소유자가 아니다. (2026-09-29 이전에는 mapper에 transport-level guard가 있었다. mapper가 이제 그 저장된 값만 옮기므로 guard는 `AssistantResult`로 이동했다.)

`evidence_ids` 키 누락도 빈 배열과 같게 취급하지 않는다. 누락은 output 계약을 무시한 provider이고, 빈 배열은 모델이 의도적으로 아무것도 인용하지 않은 것이다. 둘은 다른 관측이며 둘 다 승인되지 않는다.

**이미 내려진 `SUFFICIENT` 판정은 취소하지 않는다.** §29가 판정 단계를 generation보다 앞에 두므로 generation 경로 실패가 판정을 소급 변경할 수 없다. 대신 pipeline이 **provider를 호출하기 전에 판정을 log record로 남긴다** — 실패한 execution에는 `AIExecutionResult`가 없으므로(Invariant 20), 기록하지 않으면 실제로 일어난 판정이 결과와 함께 사라지고 §32가 Evidence Decision Failure와 Generation Failure를 구분할 수 없게 된다.

**여전히 결정이 필요한 항목.**

```
§30 / F-007 / F-008에서 GROUNDED_ANSWER의 최소 citation cardinality를 명시   ← 완료 (§30, 2026-09-23)
같은 owner에서 generation abstention("근거로 답할 수 없음")의 표현 방식을 결정  ← 미결정
```

abstention이 결정되기 전까지는, 모델이 "주어진 근거로는 답할 수 없다"고 말하려 해도 citation 없는 출력은 System Failure가 된다. cardinality가 확정됐다고 해서 이 경로가 생기는 것은 아니다.

**external API citation schema는 2026-09-23에 확정되었다 (T8 발화).** `api-specification.md` §6이 owner이며, §26은 Mapper 경계와 `evidence_id` 비노출 원칙만 소유한다. 이 문서는 어느 쪽도 다시 쓰지 않는다.

## 2.8 Conversation persistence (M2-5)

```
port      dask.conversation.repository.ConversationRepositoryPort
adapter   dask.infrastructure.persistence.InMemoryConversationRepository
저장 위치  프로세스 메모리 (dict)
```

**데이터베이스 제품을 선택하지 않았다.** `Relational Database`는 §42 Open Decision이고, ADR-003 §2.2는 Postgres 선택이 search store 결정과 결합된다고 기록한다. 그래서 M2-3이 search에 한 것과 같은 처리를 한다 — null hypothesis 구현으로 경로를 돌리고, 결정은 ADR에 남긴다. ORM이나 driver를 추가하는 것은 dependency 설치로 Open Decision을 닫는 일이므로 하지 않는다. M2-5는 **dependency를 하나도 추가하지 않았다.**

id 생성은 service가 소유한다.

```
conversation_id  conv_ + uuid4().hex   서버 생성. caller가 지정할 수 없다 (NFR-S01)
message_id       msg_  + uuid4().hex
created_at       datetime.now(UTC)
```

prefix는 값의 일부이며 파싱되는 field가 아니다. 로그나 버그 리포트에서 식별자가 무엇을 가리키는지 읽히게 하려는 것뿐이다.

동시성은 search index와 같은 규율을 따른다(NFR-P03): write는 하나의 lock에서 직렬화되고, conversation은 immutable 객체의 단일 dict 대입으로 공개되므로 reader가 반쯤 갱신된 message tuple을 보는 경우가 없다.

**Message 순서 (2026-09-24).** System-Architecture §6의 message 순서는 **저장 순서**이며 `Message.sequence`(1부터, conversation별)로 표현한다. sequence는 repository가 append의 lock 안에서 부여한다. `created_at`은 message가 만들어진 시각(메타데이터)이고 순서의 근거가 아니다 — timestamp는 lock 밖에서 읽히므로 두 turn이 T1 < T2로 찍고 B → A 순서로 저장될 수 있으며, 이전 구현은 이 정상 interleaving을 순서 위반(DATABASE System Failure)으로 거부했다. RDB adapter는 같은 transaction 안의 conversation별 counter(또는 `(conversation_id, sequence)` unique)로 같은 의미를 제공한다.

**Linearization.**

```
begin_turn       lock 안에서 turn 확인 · (새 turn) sequence 부여 + User Message · PROCESSING 공개.
                 삭제된 conversation이면 None (재생성 없음)
complete_turn    lock 안에서 Assistant Message(+ AssistantResult) sequence 부여 + COMPLETED 공개
fail_turn        lock 안에서 PROCESSING → FAILED
delete           lock 안에서 conversation, message, turn 전체 제거. 두 삭제 중 하나만 True
list / get       공개된 snapshot 하나를 읽는다
Chat 완료         complete_turn (api-specification.md §4.7)
```

turn 쓰기와 delete는 같은 lock으로 전순서가 정해진다. 따라서 삭제 이후의 쓰기는 저장되지 않고(orphan 없음), Chat과 삭제의 승자는 lock을 먼저 얻은 쪽으로 결정된다. message를 turn 없이 저장하는 쓰기는 없다(2026-09-29, §2.8.2).

read/write port를 나누지 않았다. §18이 Search를 나눈 근거는 "사용 주체와 변경 이유가 다르다"인데, Conversation 저장과 조회는 같은 use case에서 같은 주체가 쓰고 같은 이유로 바뀐다. 근거가 성립하지 않는 곳에 같은 분할을 복제하지 않는다.

### 2.8.1 AssistantResult 저장 (2026-09-29)

책임 분리는 System-Architecture §6 / §26 / §33이 소유한다. 이 절은 구현 위치만 기록한다.

```
value type    dask.conversation.models  AssistantResult / ResultSource / ResultType
projection    dask.application.assistant_result.project_assistant_result
              (EXCERPT_MAX = 800, AssistantResultProjectionError)
저장          ConversationService.complete_turn(..., result=...) — Message 하나 + COMPLETED, 원자적 쓰기 1회
표현          dask.api.v1.mappers — live Chat 응답과 Message 목록이 같은 함수를 쓴다
```

- `Message`는 ASSISTANT일 때만, 그리고 반드시 `result`를 가진다(domain invariant). `AssistantResult`는 §30 cardinality를 다시 검사한다 — 실행보다 오래 남는 사본이기 때문이다.
- `ResultSource`가 저장하는 것은 title / source_name / source_type / source_uri / `page`(int | None) / `evidence_text`(evidence content 원문 그대로)다. 공백 정규화는 mapper가 한다. score, rank, retrieval mode, evidence_id, chunk_id, document_id, span, stream, 표시 번호, page label은 필드가 없다.
- projection은 Assistant Message 저장 **전**에 실행된다. 미결정 location이나 `EXCERPT_MAX`를 넘는 evidence는 `AssistantResultProjectionError`(→ `INTERNAL_ERROR`)로 거부되고 Assistant Message는 저장되지 않는다. evidence를 자르지 않는다. 이 오류는 §31 component 실패가 아니므로 `SystemFailure`가 아니라 내부 계약 오류로 분류했다 — 이전 mapper의 같은 오류(`ValueError`)와 같은 경로다.
- `C0_CHUNK_SIZE ≤ EXCERPT_MAX`는 `tests_app/test_assistant_result.py`가 검사한다. chunk size는 설정이 아니라 C0 identity이므로(§2.2) 상수 비교로 충분하다.
- **deep immutability (2026-09-29).** `AssistantResult.sources`는 어떤 iterable을 받든 생성 시 tuple로 복사한다 — 호출자가 넘긴 list를 나중에 바꿔도 snapshot은 바뀌지 않는다. 원소는 `ResultSource`여야 하고(문자열 · dict · None 거부), `result_type`은 `ResultType`이어야 한다 — 평문 문자열은 enum과 `==`로는 같지만 `is` 검사를 통과하지 못해 cardinality 검사를 조용히 건너뛰므로 거부한다. `ResultSource`의 필드는 str / int / None 스칼라만 허용한다(`page`의 bool · float 거부). 같은 규칙을 `Conversation.messages` · `turns`와 `Message.result`에도 적용했다.

### 2.8.2 Chat logical turn (NFR-R03, 2026-09-29)

계약은 `api-specification.md` §4.3.1, 구조와 원자성 경계는 System-Architecture §33 Logical Turn이 소유한다. 이 절은 구현 위치만 기록한다.

```
domain       dask.conversation.models  Turn(claim_token 포함) / TurnStatus / TurnClaim / ClaimOutcome
             dask.conversation.errors  TurnClaimLost (내부, 외부 code 없음)
             Conversation.claim_turn / complete_turn / fail_turn — 순수 전이 함수
port         ConversationRepositoryPort.begin_turn / complete_turn / fail_turn
             (append_message는 제거됐다 — turn 없는 message 쓰기 경로가 없다)
adapter      InMemoryConversationRepository — 각 전이를 write lock 안에서 읽기 · 적용 · 공개
service      ConversationService.begin_turn — CONFLICT → TurnIdConflict, IN_PROGRESS → TurnInProgress
use case     ChatUseCase.ask → ExecutedTurn(execution 있음) | ReplayedTurn(execution 없음)
API          ChatRequest.turn_id (필수, 비어 있지 않음, ≤ 128자), 409 TURN_IN_PROGRESS / TURN_ID_CONFLICT
```

- replay를 위해 가짜 `AIExecutionResult`를 만들지 않는다. `ReplayedTurn`에는 `execution` field가 없다. 응답은 두 경우 모두 저장된 Assistant Message에서 같은 mapper로 만든다.
- **claim ownership (2026-09-29).** `ChatUseCase`는 `ConversationService.new_claim_token()`으로 token을 먼저 만들고, `begin_turn` 호출부터 완료까지를 하나의 `try`로 감싼다. 어떤 예외(`BaseException`)든 `fail_turn(token)`으로 **자기 claim만** 해제한다. `begin_turn`이 claim을 공개한 뒤 예외로 끝나도(publish-then-raise) token이 caller에게 있으므로 영구 PROCESSING이 남지 않는다. claim을 얻지 못한 시도(`TURN_IN_PROGRESS`, `TURN_ID_CONFLICT`, 공개 전 실패)의 해제는 token이 달라 no-op이고, COMPLETED turn(replay 포함)도 바뀌지 않는다. 해제 자체가 실패하면 로그만 남기고 원래 예외를 전파한다.
- `complete_turn`은 token이 turn의 현재 claim과 다르면 `TurnClaimLost`로 거부하고 아무것도 쓰지 않는다. 저장소 무결성 결함이 아니므로 `SystemFailure(DATABASE)`로 바꾸지 않는다. 현재 Chat 경로에서는 도달하지 않는다(시도는 멈출 때만 claim을 해제한다).
- 그 밖에 도메인이 거부한 전이(예: 질문이 아닌 message에 대한 답)는 `SystemFailure(DATABASE)`다.
- **scalar invariant (2026-09-29).** `Message` · `Conversation` · `Turn`은 annotation을 믿지 않고 runtime에 검사한다: 문자열 field는 실제 `str`(빈 값 거부), optional 문자열은 `None` 또는 `str`, `created_at`은 timezone-aware `datetime`(`api-specification.md` §4.1이 offset을 공개하므로 naive 거부), `sequence`는 bool이 아닌 1 이상의 `int`, enum field는 enum instance, collection은 tuple 복사 + 원소 타입 검사. 잘못된 타입은 `TypeError`, 빈 값 · 범위 위반은 `ValueError`다.
- query 결합은 저장된 User Message content와 새 query의 완전 일치다.
- turn_id는 로그에 남기지 않는다(client 값). `chat turn replayed` / `chat turn completed`(`turn_resumed`)가 결과만 기록한다.

**영속 저장소에서의 PROCESSING 복구 (M8-6, ADR-017, 2026-10-14).** 위는 기본 저장소(in-process)의 구현 기록이다. PostgreSQL 저장소(`conversation_store=postgres`, ADR-016 — 운영 활성화 전에는 `local`/`test`에서만 선택된다)는 프로세스가 죽거나 산 채로 저장소 장애를 겪으면 PROCESSING turn을 남길 수 있으므로 다음이 추가로 있다. 계약은 System-Architecture §33이 소유하고, 이 절은 구현 위치만 기록한다.

```
단일 인스턴스   dask.infrastructure.persistence.postgres_instance_lock.InstanceLock
                전용 연결(풀 밖)의 pg_try_advisory_lock(0x4441534B, 0x434F4E56), 프로세스 수명 동안 유지
시작 시 복구    dask.infrastructure.persistence.postgres_recovery.recover_orphaned_turns
                락을 쥔 직후, 요청 수락 전. 모든 PROCESSING → FAILED · claim 삭제, 한 트랜잭션
락 손실         InstanceLockMonitor(5초 간격) → composition_root.serving_gate.ServingGate 닫힘 →
                dask.api.serving가 모든 route에 INTERNAL_ERROR(500) → 종료 코드 75로 프로세스 종료
운영자 도구     python -m dask.admin.recover_turn (dry-run 기본, 서비스 정지 후에만 변경)
조립            composition_root.wiring.build_conversation_store — 표식 → 스키마 → 락 → 복구 순서
```

- 순서가 안전성의 일부다: 락을 얻기 전에는 어떤 turn도 바꾸지 않고, 복구가 끝나기 전에는 요청을 받지 않는다. 락이 거절되면 모델 로드 전에 시작이 멈춘다.
- `ChatUseCase._release`는 그대로다(best effort). 해제가 실패하면 turn은 PROCESSING으로 남고, 재시작 또는 운영자 도구가 푼다. 산 채로 남은 turn은 자동으로 풀리지 않는다.
- 이전 claim token의 `complete_turn`은 `TurnClaimLost`다. 복구된 turn의 원래 시도가 늦게 돌아와도 답은 저장되지 않는다.
- 단일 worker·단일 호스트 배포(`dask.service`, `--workers 1`)가 전제다. 둘째 인스턴스는 시작이 거절된다.

**Conversation title.** `Conversation.title`(domain property)이 첫 USER Message에서 파생한다(`api-specification.md` §4.9). 저장하지 않는다. mapper가 아니라 domain에 둔 이유: title은 Conversation의 성질이므로 API 밖의 consumer도 같은 값을 읽어야 하며, 40 code point 상한은 표시용 자르기가 아니라 title의 정의다. 더 줄여 보여주는 것은 client의 표시 문제다.

## 2.9 Conversation Context (UC-002)

전략은 System-Architecture §42.2가 소유한다(최근 N개 completed exchange의 원문, summary 없음). 이 절은 service가 그 전략을 어떤 값과 구현으로 돌리는지만 기록한다.

```
selection        dask.application.context_selection.select_conversation_context
N                conversation_context_max_exchanges = 1   (DASK_CONVERSATION_CONTEXT_MAX_EXCHANGES)
interpretation   dask.ai.retrieval.contextualization.QueryContextualizer
prompt version   contextualize-ko-v1
provider         generation과 같은 LLMPort (§2.5 — provider/model은 여전히 미결정)
```

**N = 1의 근거.** canonical 후속 질문 예시(F-003, UC-002, System-Architecture §9 / §34)는 모두 직전 exchange 하나만 참조한다. Invariant 5 / 7은 contextualization에 필요한 최소 원본 맥락을 요구하고, 더 긴 history는 §34 Case C에서 오래된 주제를 잘못 붙일 여지를 늘린다. multi-turn 평가 데이터가 없으므로 더 큰 값을 주장할 근거도 없다. `top_k`(§3)와 같은 성격의 잠정·가역 값이며 0은 허용하지 않는다(F-003을 설정으로 끄는 것은 §42.2가 제공하지 않는다).

**실행 경로.**

```
POST /api/v1/chat   plain `def` handler — FastAPI worker thread pool에서 실행
ChatUseCase
  get_owned (존재 / owner 확인)
  → begin_turn (§2.8.2) — 새 turn이면 User Message 저장 (§33), FAILED면 재사용,
                          COMPLETED면 저장된 답을 replay하고 끝, 그 밖은 409
  → get_owned (저장 후 다시 읽음 — 그 사이 완료된 exchange 포함)
  → select_conversation_context(최신 snapshot, N, 현재 질문 위치 이전의 exchange만)  Context Selection
  → AIPipeline.answer_question(AIInput)
      QueryContextualizer                          Context Interpretation
        recent_turns 없음 → NO_CONTEXT (provider 호출 없음)
        있음 → LLMPort 1회 → CONTEXT_USED | IRRELEVANT_CONTEXT
      → retrieval(effective_retrieval_query) → evidence screen(s) → sufficiency → generation
  → project_assistant_result → complete_turn (Assistant Message + AssistantResult, reply_to = 이 turn의 질문, COMPLETED)
  (claim 이후 어떤 예외든 fail_turn: PROCESSING → FAILED)
```

**Contextualization 입력 형식.** 지시문 뒤 `[입력 데이터]` 다음 줄에 `{"history": [...], "current_question": ...}` JSON 하나를 둔다(`to_prompt_json`, §2.6과 같은 직렬화). 대화 내용은 항상 한 줄짜리 JSON 문자열 안에 escape되어 들어가므로 사용자가 구분자나 header를 입력해도 prompt 구조를 위조할 수 없다. 이는 구조 분리이며, 문자열 내용에 대한 모델 동작을 보장하지는 않는다(PRD 보안 절). `contextualize-ko-v1`은 이 브랜치에서 처음 도입되어 main에 실린 적이 없으므로, 구분자 형식에서 JSON 형식으로의 변경을 새 version으로 올리지 않았다.

**비용과 지연.** 후속 질문(구조적 Context가 있는 모든 질문)은 generation 외에 provider 호출이 1회 더 발생한다. 첫 질문은 추가 호출이 없다. contextualization 출력이 계약을 어기면 System Failure(LLM)이며 Case C로 강등하지 않는다 — retrieval은 실행되지 않고 Assistant Message는 저장되지 않는다(§33).

**관측.** `dask.ai.pipeline`이 `query contextualized` 로그에 `context_usage` / 두 flag / turn 수 / prompt version을 남기고, `dask.application.chat`의 turn 완료 로그에 `context_usage`가 추가되었다. 질의 원문과 재작성 결과는 로그에 남기지 않는다(NFR-S05).

**Evidence screen ([ADR-014](adr/ADR-014-evidence-selection-policy.md) Addendum A).** `build_stack`이 만드는 `AIPipeline`은 검색과 충분성 판정 사이에서 `SemesterMismatchScreen`을 실행한다: 질문(`original_query`)이 정확히 한 학기를 말하고 근거 문서의 공식 제목이 다른 한 학기를 말할 때만 그 근거를 제거한다(그 밖에는 모두 통과). 제거만 하며(`verify_outcome`이 강제), 결과가 비면 기존 `INSUFFICIENT(EMPTY_RETRIEVAL)` 경로다. 무언가 제거했을 때만 `dask.ai.pipeline`이 `evidence screened` 로그에 screen 이름·사유 코드·제거/반환 개수·제거된 `document_id`를 남긴다(질문과 근거 내용은 남기지 않는다). `AIExecutionResult.retrieval`은 이후 단계가 받은 결과이고 제거된 근거는 실행 결과가 아니라 로그에만 있다. `RetrievalService`와 Phase 1·2 검색 평가 경로는 바뀌지 않았다. 설정 `DASK_EVIDENCE_SCREENS_ENABLED`(기본 `true`, `Settings.evidence_screens_enabled`)로 끌 수 있고, 끄면 screen이 없는 파이프라인과 같다. 시작 로그 `chat runtime assembled`에 `evidence_screens_enabled`가 남는다. System-Architecture §14·§21·§29·§37에 반영되어 있다(ADR-014 §15.7).

## 2.10 Runtime composition

M2-3~M2-5는 모든 구성요소를 구현했지만 **서버 process가 그것을 조립하는 경로가 없었다.** `create_app()`은 `build_stack()`을 호출하지 않고 `ChatUseCase(pipeline=None)`을 만들었으며, index를 채우는 production 경로도 없었다. 그래서 실제 서버의 `POST /api/v1/chat`은 항상 `SystemFailure(LLM)` → 500이었다. 조립은 test에서만 손으로 이루어졌다.

```
create_openai_app(settings)                       dask.api.app
  build_openai_llm(settings)                      model/credential 없으면 여기서 기동 실패
  build_chat_runtime(settings, llm=...)           dask.composition_root.wiring
    load_corpus_package(DASK_CORPUS_MANIFEST_PATH)  model load 전에 M-series package 검증
    build_stack(settings, llm=...)                embedding 1개 · index 1개 공유 (§17)
    bootstrap_index(parser=stack.parser, embedding=stack.embedding, search_index=stack.search_index, ...)
      prepare_document × N                       parse → chunk → embed → staging buffer
      DocumentPublicationPort.publish(전체)       registry entry + chunk, 단일 atomic publication
      mark_ready()                               전부 성공했을 때만
    build_chat_use_case(conversations, stack.pipeline)
  create_app(settings, conversations=..., chat=...)
```

**기본 composition은 바뀌지 않았다.** `create_app()`은 여전히 provider를 고르지 않는다(§2.5). generation을 원하는 배포는 provider 이름이 붙은 entrypoint를 명시적으로 실행한다.

```
uvicorn --factory dask.api.app:create_openai_app
  DASK_GENERATION_MODEL        필수. 기본값 없음
  OPENAI_API_KEY               SDK가 환경에서 직접 읽는다
  DASK_CORPUS_MANIFEST_PATH    적재할 corpus package의 manifest. 기본값 없음
  DASK_HWP_PYTHON_PATH         선택. 기본값 없음 = application과 같은 interpreter(`hwp-parser` extra의 pyhwp, ADR-006)
  DASK_CORPUS_ACTIVE_ONLY      선택. 기본값 false. true면 다른 문서가 supersede하지 않는 문서만 index·registry에 올린다 (ADR-009)
  DASK_CORPUS_EXCLUSIONS_REQUIRED          선택. 기본값 false. true면 package가 선언한 서빙 제외 정책을 반드시 적용한다 (ADR-011)
  DASK_CORPUS_SERVING_POLICY_SHA256        선택. 기본값 없음. 선언(`serving-policy.json`) 바이트의 SHA-256 핀. REQUIRED=true가 필요하다 (ADR-011)
  DASK_CORS_ALLOW_ORIGINS      브라우저 Frontend가 다른 origin일 때만. 기본값 없음 (§2.14)
```

**Bootstrap은 start-up에서 1회 실행된다.** index가 process memory에만 있으므로(§5) 질문에 답하는 process는 기동할 때 corpus를 적재해야 한다. embedding model과 index는 process당 한 번 만들어지고 request마다 만들지 않는다.

- **production path만 쓴다.** 입력은 manifest가 가리키는 원본 raw bytes다. parsed text, C0 chunk payload, embedding, benchmark 결과 같은 evaluation artifact는 읽지 않으며, `scripts.*`도 호출하지 않는다.
- **package는 canonical validator와 같은 판정을 받는다.** `composition_root.corpus_package`가 `scripts/corpus_tools.py validate`와 같은 M-series 규칙을 적용한다. 위반하면 모든 오류를 나열하고 기동을 거부한다. 대표적인 위반은 다음과 같다.
  - 미등록 raw 파일(`raw/` 하위 directory 포함), 중복 `local_path`/`document_id`
  - raw 누락, size/sha256 불일치, `raw/` 밖의 경로
  - `supersedes` 미해결/자기참조/cycle, M7 temporal 구별 불가
  - 빈 manifest
  - service는 M1 tooling을 import하지 않으므로 구현은 둘이다. 규칙은 canonical validator에서 먼저 바뀐다. `tests_app/test_corpus_package.py`는 같은 package들에 대해 두 validator의 판정과 오류 목록이 같은지, 그리고 그 판정이 기대한 PASS/FAIL인지를 함께 검사한다.
  - manifest는 **한 번만** 읽는다. 검증한 record가 곧 load하는 record이므로, 검증 뒤 manifest를 교체해도 load되는 내용은 달라지지 않는다. raw 파일은 load할 때 경로 containment와 size·sha256을 다시 확인한다.
- **manifest는 입력 형식으로만 읽는다.** `SourceDocument`로 넘어가는 것은 F-004/§24 field(`document_id`, `source_type`, `title`, `source_attachment_name`, `source_url`)뿐이다. 그 밖의 field(`supersedes`·`topic_slug`·날짜·`sha256`·`size_bytes`)는 package 검증에만 쓰이고 service model로 넘어가지 않는다. corpus 의미의 owner는 여전히 corpus-manifest-spec이다. **예외 한 가지(ADR-009):** `DASK_CORPUS_ACTIVE_ONLY=true`이면 `supersedes`가 같은 read의 records에서 active 문서 집합을 정하는 데 쓰인다(`corpus_package.select_active`). 그래도 `SourceDocument`에는 아무 field도 추가되지 않고, 선택은 `bootstrap_index` 앞에서 끝난다.
- **active selection(ADR-009, 기본 off).** `DASK_CORPUS_ACTIVE_ONLY=true`이면 `bootstrap.load_corpus`가 검증된 records에 `select_active`를 적용하고, 다른 문서에 직접 supersede되지 않은 문서만 `bootstrap_index`에 넘긴다. registry·dense·BM25는 이 active 집합 하나만 받으므로 membership 불일치가 생기지 않고, 단일 publication의 atomic 보장도 그대로다. superseded 문서는 manifest와 raw에 남지만 index·registry에는 없다(`GET /documents/{id}` 404). fork(한 문서를 둘 이상이 supersede), cross-topic edge, 계보 전체의 날짜 역전(날짜가 `null`인 중간 문서는 건너뛰고 비교), 형식·달력이 잘못된 `published_at`은 M-series가 허용하지만 최신 문서를 추측할 수 없으므로 **시작을 거부**한다(오류에 document id·날짜·관계 포함). 실행 순서는 manifest 읽기 → M-series 검증·raw SHA-256 검증 → selection → raw 로딩 → active 문서 인덱싱이며, selection은 embedding model을 만들기 전이지만 최초 raw 읽기보다 먼저는 아니다. 끄면(기본) 아무것도 바뀌지 않고, `load_corpus_package()`/`bootstrap_index()`와 평가 runner는 정책과 무관하게 전체 corpus를 쓴다. 시작 로그는 `corpus_document_count`(전체)와 `indexed_document_count`(실제), `superseded_document_count`를 구분한다.
- **서빙 제외 정책(ADR-011, 기본 off).** package는 manifest 멤버십을 유지한 채 일부 문서를 서빙에서 뺄 수 있다. package 디렉터리의 `index-exclusions.jsonl`(제외 문서와 `reason_code`)과 `serving-policy.json`(그 파일의 SHA-256·줄 수를 묶는 선언)이 정책이고, 운영자가 `DASK_CORPUS_EXCLUSIONS_REQUIRED`(필수 여부)와 선택 핀 `DASK_CORPUS_SERVING_POLICY_SHA256`으로 적용을 선언한다. `bootstrap.load_corpus`가 M-series·raw 검증 → 정책 해석 → ADR-009 선택(전체 레코드) → 제외 → 서빙 집합 판정(`X8`)의 순서로 처리하고, 거부는 `ServingPolicyError`로 임베딩 모델을 만들기 전에 시작을 막는다. `wiring.build_chat_runtime`은 두 설정을 넘기고 **`LoadedCorpus.served`**를 `bootstrap_index`에 넘긴다. 그래서 dense index·BM25·registry와 Document API가 하나의 집합을 보고, 제외 문서는 `GET /documents/{id}` 404다. preflight와 `corpus_check`는 같은 `load_corpus`를 같은 설정으로 호출한다(선언이 있는 package가 `load_corpus_package` 분기로 preflight를 통과하는 일은 없다). 정책 파일이 없고 설정을 건드리지 않으면 이전과 같다(Pilot). 시작 로그의 `corpus_document_count`(manifest 전체), `superseded_document_count`(ADR-009가 뺀 수, 더 이상 `corpus − indexed`가 아니다), `excluded_document_count`(정책 전체 집합), `indexed_document_count`(서빙 집합)는 서로 다른 집합이며, 한 문서가 superseded이면서 제외일 수 있어 `indexed = corpus − |superseded ∪ excluded|`다. 운영 절차와 출력 형식은 `deploy/README.md`.
- **target은 비어 있고 not ready여야 한다.** 이미 chunk가 들어 있는 index는 작업을 시작하기 전에 거부한다. ready index도 거부한다. 검증된 package 밖의 문서가 새 corpus와 함께 ready가 되는 것을 막기 위해서다.
- **all-or-nothing.** 모든 문서를 staging buffer에 parse·chunk·embed한 뒤, 한 번의 publication으로 반영한다(registry가 있으면 registry entry와 chunk를 함께, 없으면 `index()` 1회). 이 단계는 atomic하다. parser·embedding·publication 중 어느 단계가 실패해도 target index와 registry(caller가 넘긴 index 포함)는 그대로이고 not ready로 남는다. 원인을 고치면 같은 index로 다시 bootstrap할 수 있다. 부분 적재된 index가 ready가 되면 누락 문서가 empty retrieval로 관측되기 때문이다(§31).
- **corpus 미설정** 상태에서는 적재할 것이 없으므로 적재가 완료된 것이다. runtime은 index를 **ready + 0 entries**(빈 Knowledge Base)로 만들고, 이때 `/chat`은 `INSUFFICIENT_EVIDENCE`를 반환한다. 문서는 Document API(§2.11)로 들어온다. *(2026-09-23 변경. 이전에는 not ready로 남아 `/chat`이 SEARCH_STORE System Failure였다. Document API의 `201`은 "즉시 Retrieval 대상"을 뜻하므로, 영원히 ready가 되지 않는 index에서는 그 계약을 지킬 수 없다.)* readiness gate 자체는 바뀌지 않았다 — corpus 적재가 실패한 index는 여전히 not ready이고 검색은 System Failure다. 빈 manifest는 여전히 canonical validator가 거부한다.
- **registry.** 적재된 각 문서는 manifest `document_id`와 원본 bytes의 SHA-256으로 document registry에도 등록된다(§2.11). chunk와 registry entry는 **하나의 publication 단계**로 함께 반영되고, 그 뒤에 `mark_ready()`가 온다. 따라서 corpus 문서는 `GET /api/v1/documents/{id}`로 조회되고, 같은 bytes의 업로드는 409다.

### 2.10.1 실행된 runtime smoke (관측 기록, 결정 아님)

```
일자        2026-09-23
경로        uvicorn --factory dask.api.app:create_openai_app → 실제 HTTP
corpus     pilot-v0.1 manifest 7문서 (PDF 6 + HWP 1) → 159 chunk, dim 1792, ready
embedding  kanana-nano-2.1b-embedding (cuda)
provider   OpenAI Responses, model gpt-5.4-nano  ← §2.5.4와 같은 smoke용 값. default 아님
결과        POST /api/v1/chat 3회 모두 200 GROUNDED_ANSWER, citation 1~5건
           HWP citation은 location = null (api-specification.md §6)
```

관측된 이슈 1건. 수정하지 않았고, 소유자는 F-009/F-012 및 §2.7.1이다.

```
corpus 밖 질문("오늘 점심 급식 메뉴")에 대해 모델은 답변 텍스트로는 "근거에 없다"고 abstain했다.
그러나 결과는 GROUNDED_ANSWER + citation 5건이었다.
§2.4 presence 판정이 SUFFICIENT를 냈고, abstention 표현이 미결정이므로(§2.7.1)
citation 없는 출력은 System Failure가 되기 때문이다. 결과적으로 모델은 모든 근거를 인용했다.
```

## 2.11 Document registration (Document API)

`POST /api/v1/documents`는 새 indexing 구조가 아니라 기존 경로를 HTTP로 노출한 것이다. 외부 계약은 `api-specification.md` §4.4 / §4.5가 소유한다.

```
router.register_document                      dask.api.v1.router       (plain def → threadpool)
  DocumentUseCase.register                    dask.application         입력 확인, 미구성 상태
    DocumentRegistrationService.register      dask.knowledge
      detect_source_type(bytes)               PDF | HWP | None → 415
      SHA-256 → registry.reserve(hash)        이미 있음/예약됨 → 409
      DocumentIndexingService.prepare_document  기존 경로: P0 parse → C0 chunk → embed (쓰기 없음)
      DocumentPublicationPort.publish(...)    registry entry + chunk를 한 번에 visible
```

`prepare_document`는 `index_document`에서 index 쓰기만 뺀 것이다(`index_document` = prepare + `SearchIndexPort.index`). parse·chunk·embed 구현은 바뀌지 않았다.

조립은 `build_chat_runtime`이 한다. `stack.indexing`을 그대로 쓰므로 업로드 문서는 retrieval이 읽는 parser·embedding·index와 같은 인스턴스에 들어간다(§17). 기본 `create_app`은 embedding model을 로드하지 않으므로 등록은 System Failure(500)이고 조회는 빈 registry에서 404다 — `ChatUseCase`가 LLM 미구성을 다루는 방식과 같다.

**형식 판정 (M2 결정).** bytes에서 판정하며 확장자·Content-Type은 쓰지 않는다. PDF는 첫 1024 bytes 안의 `%PDF-`, HWP는 OLE2 Compound File magic + 64-byte 정렬 위치의 `HWP Document File` FileHeader signature다. HWP 판정은 **CFB parse가 아니라 signature 검사**다. 오탐(signature를 가진 non-HWP OLE2 파일)은 parser가 PARSER System Failure로 거부하므로 조용히 색인되지 않고, 최악의 경우 415 대신 500이다. 판정 결과는 다시 parser의 `supported_source_types`와 대조한다.

**Document registry (provisional, §42).** 새 port `DocumentRegistryPort`(Knowledge 소유)와 in-process adapter `InMemoryDocumentRegistry`. 기존 저장 구조에는 문서 metadata와 content hash를 둘 곳이 없었다 — search index는 chunk 단위 read model이고 ADR-003이 교체할 수 있으므로 소유자가 아니다. registry의 수명은 index와 같다(둘 다 process memory). 재시작하면 함께 비워지므로 한쪽만 문서를 기억하는 상태가 생기지 않는다. RDB 제품은 선택하지 않았다(§2.8과 같은 이유).

**단일 publication 경계 (M2 결정).** registry와 index는 서로 다른 store지만 **하나의 visibility 단계**를 공유한다.

```
PublicationCell   current          immutable mapping { "search_index": index 세대, "document_registry": registry 세대 }
                  attach(...)      store 등록. 1개면 standalone, 2개 이상이면 coupled
                  transaction(b)   lock 획득 → current 읽기 → b(current)로 다음 세대 구성 → 검증 → 대입 1회
```

**Coupling lifecycle.**

- index는 생성 시 자기 cell에 attach한다 → **standalone**. `index()`(search-only write)가 허용된다. `build_stack`만으로 만든 index, 단위 테스트의 index, registry 없이 부르는 `bootstrap_index`가 여기에 해당한다.
- registry가 그 cell에 attach하면 **coupled**가 된다. 결합은 cell이 아무것도 publish하지 않았을 때만 가능하고(이미 chunk가 있는 index에 registry를 붙이지 않는다), 해제되지 않는다. cell당 registry는 하나다 — `InMemoryDocumentRegistry.coupled_to(index)`는 이미 결합된 registry가 있으면 그것을 돌려준다(시작 적재 실패 후 같은 index로 재시도하는 경우). runtime은 `build_chat_runtime`에서 항상 결합한다.

**Coupled cell이 거부하는 것 (cell이 직접 강제).**

- transaction 결과가 모든 attached store의 세대를 포함하지 않으면 `PartialPublicationError` — search-only(`index()`, 그것을 부르는 `index_document`, registry 없는 bootstrap commit)와 registry-only write가 publication 전에 거부된다.
- 두 store 세대를 모두 포함해도, 후보 상태에서 index의 document 집합과 registry의 document 집합이 다르면 `PartialPublicationError`(registry가 attach할 때 등록한 invariant). 즉 누가 transaction을 만들었든 split 상태는 publish되지 않는다.
- `bootstrap_index(registry=None)`는 coupled index를 작업 시작 전에 `ValueError`로 거부한다. 이 fail-fast가 없더라도 위의 cell 검사가 commit을 거부한다.

**정상 writer.** `InMemoryDocumentPublisher`는 한 transaction 안에서 index 다음 세대(`stage`: dimension·중복 chunk/document·traceability 검증, matrix 조립)와 registry 다음 세대(`stage`: document_id 중복 검증)를 모두 만들고, cell이 검증 후 대입 1회로 둘을 동시에 반영한다. documents와 chunks의 document 집합이 다르면 staging 전에 거부한다. registration 경로에는 index를 먼저 commit하는 단계가 **없으므로** 실패 시 되돌릴 것도 없다(rollback·보상 삭제 없음).

**Lock 소유.** lock은 cell 내부에만 있고, transaction 밖에서 publish하는 API가 없다. 다른 thread가 transaction을 소유하는 동안 두 번째 writer는 lock에서 대기하고, 대기 후 앞 writer가 publish한 세대 위에서 build한다. 같은 thread의 중첩 transaction은 `PartialPublicationError`로 거부된다(deadlock·중간 publish 방지).

reader(`search`, `get`, `len`)는 lock 없이 세대 참조를 한 번 읽는다.

**보장되는 invariant.**

```
201     응답 전에 registry get과 retrieval 모두에서 보인다 (같은 대입으로 반영됨)
500     registry에도 index에도 없다 — publication 실패를 포함한 모든 단계에서 아무것도 반영되지 않았다
        hash 예약은 해제되므로 같은 bytes는 다시 201이 될 수 있다
동시성   coupled cell에서는 어떤 시점에도 registry만 있거나 index만 있는 문서가 publish되지 않는다
        (cell이 모든 publication 후보에 대해 검사한다)
        같은 bytes의 동시 업로드는 예약 단계에서 하나만 통과하고 나머지는 409다
```

예약(reserve/release)은 publish되는 상태가 아니라 writer 쪽 상태이며 registry 자체 lock으로 보호된다. publisher는 publication이 끝난 **뒤에** 예약을 소비하므로, 어느 순간에도 선점된 hash는 "예약됨" 또는 "published" 중 하나 이상이고 동시 `reserve`는 실패한다. registry의 read(`get`/`len`)도 index와 같은 immutable 세대 모델을 쓰므로 batch 일부만 관측되는 일이 없다.

**중복 (NFR-D02).** 기준은 원본 bytes SHA-256 하나다. 파일명·title·경로는 기준이 아니다. §2.3.3의 `document_id` 재등록 거부는 그대로 유지되며, 이것과 별개의 층이다. corpus manifest의 두 record가 같은 bytes를 가지는 것은 허용한다 — corpus 멤버십은 corpus-manifest-spec 소유이고 그 spec은 이를 금지하지 않는다.

**`document_id`.** 업로드 문서는 `doc_` + `uuid4().hex`(`conv_` / `msg_`와 같은 규칙). 기동 시 corpus 문서는 manifest `document_id`를 그대로 쓴다. 두 형식은 같은 registry와 index를 공유하며, 둘 다 중복 id를 거부한다.


## 2.12 Sparse leg — BM25 (M4-2, provisional)

계약은 System-Architecture §22.1이 소유한다. 이 절은 M4-2 구현 선택만 기록한다. 품질 결론은 없다.

**구현: in-house BM25 (표준 라이브러리만).** 후보 비교 (소스 확인: `rank-bm25 0.2.2`, `bm25s 0.3.11`):

| 후보 | 관찰 | 판단 |
|---|---|---|
| `rank_bm25` 0.2.2 | numpy 의존. IDF `log((N−n+0.5)/(n+0.5))`가 음수면 `ε·평균 IDF`로 바꾼다(corpus 전체에 의존하는 비표준 floor). `get_top_n`은 `argsort` 순서로 tie를 처리. incremental add 없음. 2022년 이후 release 없음 | tie 규칙과 IDF를 우리가 소유하지 못한다 |
| `bm25s` 0.3.11 | numpy 필수, scipy/numba/PyStemmer optional. 기본 score dtype float32. 기본 tokenizer `\w\w+`는 1글자 token을 버린다(한국어 1음절 단어 손실) | 규모 대비 과함. float32는 exact tie 판정을 흐린다 |
| in-house | 식이 수십 줄. float64, 정렬된 합산 순서, tie 규칙을 코드에 고정. 추가 의존성 0 | **채택** |

```
idf(t)  = ln(1 + (N − df + 0.5)/(df + 0.5))        음수 없음 (Lucene 식)
score   = Σ_{distinct t ∈ q} idf·tf·(k1+1)/(tf + k1·(1 − b + b·|c|/avgdl))
k1 = 1.2, b = 0.75                                   provisional (Lucene 기본값)
N, df, avgdl = 읽은 generation의 전체 C0 chunk 기준
```

`SCORING_ID = bm25-lucene-idf-k1=1.2-b=0.75+nfkc-casefold-word-hangul-bigram-v1`. k1·b·tokenizer 값은 §22.1대로 Phase 2 benchmark 소유다. 이 id는 run이 무엇을 측정했는지 기록하기 위한 것이다.

**Tokenizer (provisional).** NFKC → casefold → Unicode 문자/숫자 연속(`[^\W_]+`) → 한글 구간은 음절 bigram(1음절이면 그대로), 그 외 구간(숫자·Latin·한자)은 통째로 token. 문장부호·공백·`_`는 구분자이고 token이 되지 않는다. query와 document에 같은 함수를 쓴다.

- whitespace / 단어 단위: 조사·붙여쓰기 때문에 "기숙사에서"와 "기숙사", "학사일정"과 "학사 일정"이 일치하지 않는다 → 기각
- 형태소 분석기: 사전과 모델 버전이 run identity에 추가된다. 필요 근거가 없다 → 도입하지 않음
- 음절 bigram: 사전 없이 조사와 띄어쓰기 차이를 흡수한다(Lucene CJK bigram과 같은 접근) → 채택

**Ranking.** dense와 같은 semantics(max chunk, 대표 = 최고점 chunk, 동률 → 최소 `chunk_id`, score desc → `document_id` asc). 단, **query term을 하나도 공유하지 않는 문서는 반환하지 않는다**(score 0 = 비매칭). 그래서 sparse leg는 `top_k`보다 짧을 수 있고, term이 없는 query는 빈 ranking이다. cosine은 모든 chunk에 정의되므로 dense leg는 모든 문서를 순위화한다.

**Publication.** `build_hybrid_indexes(dense)`가 BM25 index를 dense index의 `PublicationCell`에 attach한다(`InMemoryBm25Index.coupled_to`). pair를 만드는 곳은 여기뿐이다. registry도 같은 cell에 attach하면 cell은 3개 store를 가진다.

- `InMemoryDocumentPublisher(sparse_index=...)`가 한 transaction에서 dense·sparse·registry를 stage하고 대입 1회로 publish한다. 셋 중 어느 stage가 실패해도 이전 세대가 그대로 남는다.
- cell은 store 하나라도 빠진 write를 거부한다(`PartialPublicationError`). BM25 index는 invariant를 등록한다: 후보 세대에서 두 index의 chunk가 `(chunk_id, document_id, content, source, source_location)` 단위로 같아야 publish된다.
- sparse index가 있는 cell에 sparse 없이 publisher를 만들면 조립 시점에 거부한다.
- `bootstrap_index(sparse_index=...)`는 registry를 요구하고, 같은 prepared chunk를 한 번에 publish한 뒤 두 index를 함께 ready로 표시한다.

**`HYBRID` mode는 열지 않는다 (M4-2 결정, M4-3에서 대체됨 — §2.13).** BM25 leg와 one-generation `HybridReadPort`는 동작하지만 `FusionPolicy` 구현(RRF)은 M4-3이다. 임시 fusion으로 mode를 열면 "hybrid" 결과가 측정 대상이 아닌 것을 측정하게 된다. 그래서 `require_assemblable_retrieval_mode`는 계속 `HYBRID`/`HYBRID_RERANK`를 기동 시 거부하고, `build_stack`(DENSE)은 sparse index를 만들지 않는다. BM25 leg는 `build_hybrid_indexes` + `bootstrap_index`로 integration/smoke에서만 조립된다.

**Pilot smoke (관측 기록, 결정 아님).** `DASK_SMOKE_EMBEDDING=1 pytest tests_app/test_hybrid_pilot_smoke.py`: 7 documents / 159 C0 chunks가 두 index에 동일하게 들어가고, 5개 query에서 두 leg 모두 document ranking과 traceability를 지킨다. hybrid cell의 dense leg는 Phase 1 DENSE stack의 결과와 같다. 성능 비교는 하지 않았다(M4-4 benchmark 소유).

## 2.13 Fusion — RRF와 production `HYBRID` (M4-3, provisional)

계약(fusion identity, 대표 passage, `candidate_depth >= top_k`)은 System-Architecture §22.1이 소유한다. 이 절은 M4-3 구현 선택만 기록한다. **품질 결론은 없다.** RRF k와 `candidate_depth`는 benchmark로 튜닝하지 않았고, 측정은 M4-4 Phase 2 benchmark protocol이 소유한다.

**RRF.** `dask.ai.retrieval.rrf.ReciprocalRankFusionPolicy` (AI retrieval policy. infrastructure adapter는 fusion을 하지 않는다).

```
RRF(d) = Σ_{d를 반환한 leg} 1 / (k + rank_leg(d))      rank는 1-based
k = 60                     provisional, FUSION_ID = "rrf-k=60"
합산                        math.fsum (정확 반올림 → leg 도착 순서와 무관)
정렬                        fused score desc → document_id Unicode asc
```

- leg의 raw score(cosine, BM25)는 읽지 않는다. scale이 다른 두 score를 비교하거나 정규화하지 않는다.
- 한 leg만 반환한 문서도 정상 후보다. 그 leg의 항 하나만 받는다. sparse leg가 depth보다 짧거나 비어도 오류가 아니다. 두 leg가 모두 비면 결과도 비고, 이는 정상 empty retrieval이다.
- 같은 leg 이름이 두 번 들어오면 거부한다. 한 leg 안의 중복 문서는 `RankedCandidates`가 거부한다.

**k 후보 비교** (depth D = 20 기준):

| k | rank 1 | rank 5 | rank 20 | rank1/rank5 | rank1/rank20 |
|---|---|---|---|---|---|
| 20 | 0.0476 | 0.0400 | 0.0250 | 1.19 | 1.90 |
| 60 | 0.0164 | 0.0154 | 0.0125 | 1.07 | 1.31 |
| 100 | 0.0099 | 0.0095 | 0.0083 | 1.04 | 1.19 |

- 세 값 모두 D < k + 2이므로 2/(k+D) > 1/(k+1)이다. 즉 두 leg가 모두 반환한 문서는 한 leg만 반환한 문서보다 항상 위다. k는 그 안에서 순위 위치가 얼마나 중요한지만 바꾼다.
- k = 20은 한 leg의 상위 rank를 강하게 반영한다. k = 100은 rank 1과 rank 20의 차이가 19%라서 거의 등장 횟수 투표가 된다.
- k = 60은 둘 사이이고, 원 논문(Cormack et al., SIGIR 2009)과 주요 검색 엔진의 기본값이다. → **채택 (provisional)**
- 경계는 D = k + 2다(k = 60이면 62). 두 leg 모두 최하위 rank D인 합의 문서의 점수 2/(k+D)와 한 leg만 rank 1로 반환한 문서의 점수 1/(k+1)을 비교하면:
  - D < k + 2 (D ≤ 61): 2/(k+D) > 1/(k+1). 합의 문서가 항상 위다.
  - D = k + 2 (D = 62): 2/(k+D) = 1/(k+1). 경계상 동률이 가능하고, 동률은 `document_id` 오름차순으로 갈리므로 단일 leg 문서가 위에 올 수 있다. 위 성질은 이미 보장되지 않는다.
  - D > k + 2 (D ≥ 63): 단일 leg rank 1 문서가 합의 문서의 하위 조합보다 엄격히 높은 점수를 받을 수 있다(역전).
  두 값은 함께 재검토한다. (M4-4에서 수학 정정. 코드 동작은 바뀌지 않았다.)

**`candidate_depth` = 20 (provisional).** 설정 `DASK_RETRIEVAL_CANDIDATE_DEPTH`, 기본값 `DEFAULT_RETRIEVAL_CANDIDATE_DEPTH`. HYBRID에서만 읽고 DENSE는 읽지 않는다.

| 후보 | 판단 |
|---|---|
| 5 (= top_k) | leg 하나의 top_k 밖에 있는 문서가 fusion에 들어올 수 없다. 두 leg의 합의가 top_k 안쪽에서만 계산된다 → 기각 |
| 10 | 가능. 다만 top_k를 per-request로 올릴 여지가 두 배뿐이다 |
| **20** | top_k(5)의 4배. 한 leg의 하위 rank 문서도 fusion에 들어온다. M4-5 reranker가 채점할 목록이 작게 유지된다. RRF k=60과 D < k + 2 관계를 지킨다 → **채택** |
| 50 | 현재 corpus(7 문서)에서는 20과 결과가 같다. 50 < k + 2(62)이므로 위 성질은 **유지된다**. 다만 top_k 대비 이점의 근거가 없고 reranker가 채점할 목록만 커진다 → 기각 (M4-4 정정: 이전 판단의 "D > k + 2" 서술은 틀렸다) |

pilot corpus는 7 문서이므로 depth 20에서 dense leg는 corpus 전체를 반환한다. corpus가 커지면(T5) 이 값의 의미가 달라지므로 M4-4 benchmark가 측정한다. `candidate_depth >= top_k` 위반은 기동 시(`RetrievalService` 생성) 거부된다.

**Representative passage** (M4-1 규칙 유지): 더 좋은 rank를 준 leg의 passage, rank 동률 → 최소 `chunk_id`. RRF fused score로 passage를 고르지 않는다.

**`retrieval_score`.** HYBRID의 `RetrievedEvidence.retrieval_score`는 최종 stage score, 즉 RRF fused score다(DENSE는 cosine 그대로). 두 값은 서로 calibrate되지 않은 다른 척도이며 mode 간에 비교하지 않는다. external API는 score를 노출하지 않는다(api-specification §6.3, 변경 없음).

**Production `HYBRID`.** `DASK_RETRIEVAL_MODE=HYBRID`로 기동한다.

```
build_stack(HYBRID)
  InMemoryExactSearchIndex ─┐ 같은 PublicationCell (+ document registry)
  InMemoryBm25Index ────────┘ readiness flag 1개
  PublicationHybridReader                  같은 generation에서 두 leg
  ReciprocalRankFusionPolicy(k=60)         AI retrieval
  RetrievalService(hybrid=HybridComponents(depth=20))
query → embed → dense ∥ BM25 (depth 20) → RRF → 대표 passage → top_k
      → Evidence Sufficiency → Generation → Citation
```

- start-up corpus(`bootstrap_index`)와 Document API upload는 같은 publisher를 쓴다. 둘 다 registry, dense, BM25를 한 transaction으로 publish한다. 셋 중 하나라도 stage가 실패하면 이전 generation이 그대로 남는다.
- `DENSE`는 이전과 같다. BM25 index, reader, RRF를 만들지 않고, `RetrievalService`는 `SearchPort`만 읽는다.
- ~~`HYBRID_RERANK`는 모든 entry point에서 기동을 거부한다("reranker is not implemented").~~ → M4-6에서 대체(§2.15). 어떤 mode도 다른 mode로 fallback하지 않는다.
- `RetrievalTrace.strategy`는 `DENSE` / `HYBRID`를 구분한다. leg별 score, fused score, latency trace(§22 확장)는 M4-4에서 필요한 만큼 추가한다. run이 무엇을 측정했는지는 `SCORING_ID`, `FUSION_ID`, `candidate_depth`로 기록할 수 있다.

**Atomic readiness (M4-2 리뷰 P2-01).** 이전에는 dense와 sparse가 각자 `_ready`를 가졌다. 그래서 bootstrap 중 "dense ready, sparse not ready"를 hybrid reader가 볼 수 있었다(fail-closed였지만 split state였다). 비교한 설계:

| 설계 | 변경 | 판단 |
|---|---|---|
| A. readiness를 `PublicationCell`로 이동 | cell에 flag 1개와 `mark_ready()`. index의 `is_ready`/`mark_ready`는 cell에 위임 | 단독 dense는 전용 cell이라 동작이 그대로다. coupled cell에는 flag가 하나뿐이라 split이 표현될 수 없다 → **채택** |
| B. 별도 `HybridReadiness` 객체를 두 index에 주입 | 새 타입, 생성자 인자, wiring 변경 | 단독 dense에도 경로가 하나 더 생긴다. A보다 크다 → 기각 |

hybrid reader는 readiness를 먼저 읽고 그다음 generation을 읽는다. loader는 publish한 뒤 ready를 표시하므로, ready를 본 read는 적재된 generation을 읽는다.

**Document API sparse wiring (P2-02).** `RetrievalStack.sparse_index`가 HYBRID의 BM25 index를 노출하고, `build_document_use_case`가 이 index를 publisher에 넘긴다. publisher는 cell에 attach된 sparse index와 다른 index(또는 누락)를 조립 시점에 거부한다.

**Tokenizer (P2-03).** `_script_runs`가 run에 문자를 `+`로 이어 붙여 한 단어 안에서 O(n²)이었다. `itertools.groupby` + `join`으로 바꿔 선형이 되었다. 출력은 같다(M4-2 구현을 oracle로 한 500개 random 입력 비교, 기존 fixture 전부 통과). 측정: 한 단어 100k / 400k 글자에서 0.15 s / 2.3 s → 0.01 s / 0.05 s. `TOKENIZER_ID`는 바뀌지 않는다.

**Query 길이 제한은 도입하지 않는다.** `POST /chat`의 `query`에는 현재 길이 제한이 없다(api-specification §4.3). 선형 tokenizer 이후 BM25 read 비용은 O(|query| + index postings)이고, 같은 query는 embedding과 LLM에도 그대로 들어간다. 따라서 BM25는 제한이 필요한 유일한 지점이 아니다. 제한 값은 external API 계약이므로 api-specification 소유자가 전체 경로(embedding, LLM context, request body)를 보고 정해야 한다. 여기서 임의 값을 넣지 않는다(§6 참조). → 2026-10-01 api-specification §4.3이 상한을 정했다: 1000 code points, 초과 시 400 `INVALID_REQUEST`, 모든 retrieval mode 공통(§2.15).

**Pilot smoke (관측 기록, 결정 아님, 2026-09-28).** RTX 4090, Kanana `32c1bcca…`, pilot-v0.1 7 documents. `DASK_SMOKE_EMBEDDING=1 pytest -s tests_app/test_hybrid_pilot_smoke.py`: 5개 query 모두 production HYBRID의 최종 순서와 `retrieval_score`가 두 leg rank로 독립 계산한 RRF와 같다. 대표 chunk는 M4-1 규칙대로다. DENSE control 결과는 바뀌지 않았다. "방과후"에서 BM25는 1개 문서만 반환했고 정상 fusion되었다. 이 관측은 correctness 확인이며 **Dense 대비 Hybrid의 품질 우열을 뜻하지 않는다**(M4-4 benchmark 소유).

## 2.14 Browser CORS (2026-09-29)

브라우저의 Web Frontend가 Backend와 다른 origin에서 `/api/v1`을 호출하려면 CORS 허용이 필요하다. **허용 origin은 배포(runtime) 설정이며 external API 계약이 아니다**(api-specification §2.3). 어떤 Frontend를 서비스하는지는 배포가 정하므로 application은 어떤 origin도 기본값으로 두지 않는다. localhost도 마찬가지이고, production origin을 코드에 두지 않는다.

```
DASK_CORS_ALLOW_ORIGINS=http://localhost:5173,http://127.0.0.1:5173
```

- 쉼표로 구분하며, 각 항목의 앞뒤 공백은 제거한다. 값은 브라우저가 보내는 `Origin` header와 **정확히 같은 문자열**이어야 한다(`scheme://host[:port]`).
- **미설정 또는 빈 값이면 CORS middleware를 등록하지 않는다.** same-origin만 동작하며, CORS 도입 전과 응답이 같다. 이 경우 preflight(`OPTIONS`)는 기존대로 405 `METHOD_NOT_ALLOWED`다. 근거는 세 가지다. (1) fail-closed — 변수를 빠뜨린 배포가 우연히 열리지 않는다. (2) 기존 동작과 같아 regression이 없다. (3) `DASK_GENERATION_MODEL` / `DASK_CORPUS_MANIFEST_PATH`와 같은 원칙으로, 배포가 할 선택을 기본값으로 대신 하지 않는다. `DASK_ENVIRONMENT=local`일 때 localhost를 자동 허용하는 방식은 암묵적이고, environment 설정을 빠뜨린 배포에서 그대로 열리므로 채택하지 않았다.
- **브라우저가 보내는 canonical serialized origin과 정확히 같은 값만 받는다.** "URL처럼 보이면 허용"이 아니다. Starlette는 origin을 문자열로 정확히 비교하므로, 유효한 URL이어도 브라우저의 표기와 한 글자라도 다르면 에러 없이 영원히 매칭되지 않는다(예: `http://localhost:05173` — 브라우저는 `:5173`을 보낸다). 그래서 기동 시점에 각 값의 브라우저 표기(WHATWG URL origin serialization)를 계산하고, 입력이 그것과 다르면 올바른 값을 알려 주며 `ValueError`로 거부한다. 표기가 같은 두 값은 중복으로 거부한다.
- **지원 범위.** WHATWG URL parser를 재구현하지 않는다. 대신 브라우저가 host를 다시 쓰지 않아 입력 문자열이 곧 브라우저 표기임을 이 코드가 확실히 판정할 수 있는 좁은 범위(localhost와 일반 ASCII hostname, canonical IPv4, canonical IPv6)만 받는다. 그 범위 밖은 브라우저에서 정상인 origin이라도 추측하지 않고 기동 시점에 거부한다 — silent mismatch보다 명확한 실패를 택한다.

  ```
  scheme   http | https (소문자)
  host     domain  — [a-z0-9-._]만, 빈 label 없음, xn-- label 없음. 브라우저는 이런 host를
                     바꾸지 않고 보낸다. 길이·hyphen 규칙은 두지 않는다(브라우저도 적용하지 않는다)
           IPv4    — 마지막 label이 숫자(또는 0x…)면 브라우저는 IPv4로 읽는다.
                     canonical dotted quad(127.0.0.1)만 받는다
           IPv6    — [...] 안의 값이 compressed 소문자 표기(RFC 5952, [::1])일 때만.
                     zone id와 IPv4 내장 표기는 받지 않는다. IPv4-mapped 주소(::ffff:0:0/96)는
                     표기와 무관하게(::ffff:102:304 포함) 주소 의미로 판정해 거부한다
  port     없음, 또는 1–65535의 leading zero 없는 십진수. scheme 기본 port(:80 / :443)는 없음
  그 외    path · query · fragment · 끝의 / · \ · userinfo · * · null · 빈 항목 · 중복 모두 거부
  ```

  **IDN hostname은 지원하지 않는다.** Unicode hostname(`https://éxample.com`)과 그 punycode 형식(`https://xn--fa-hia.de`처럼 `xn--`로 시작하는 label이 있는 host) 모두 "IDN/punycode hostname은 지원하지 않는다"는 이유로 기동 시점에 거부한다. 브라우저는 IDN을 UTS #46으로 처리하는데, 이 code base는 그것을 구현하지 않으므로 설정 값이 브라우저 표기와 같은지 판정할 수 없다. 이는 browser canonicalization mismatch를 피하기 위한 fail-fast 제한이며, 브라우저에서 유효한 IDN origin도 거부된다. IDN 도메인에서 Frontend를 서비스해야 할 때 UTS #46 호환 처리를 별도로 설계한다(T17).

  거부 예: `http://localhost:05173`, `https://example.com:`, `http://[0:0:0:0:0:0:0:1]:5173`(→ `[::1]`), `http://LOCALHOST`, `https://éxample.com`, `https://xn--fa-hia.de`(IDN 미지원), `https://%65xample.com`, `https://127.1`, `https://256.256.256.256`, `https://example.com\path`. 허용 예: `http://localhost`, `http://localhost:5173`, `http://127.0.0.1:5173`, `http://[::1]:5173`, `https://example.com:8443`.
- 형식은 맞지만 Frontend의 실제 origin과 다른 값(예: port 불일치)은 코드로 잡을 수 없다. 브라우저 개발자 도구의 요청 `Origin` header 값을 그대로 복사해 넣는다. 적용된 목록은 기동 로그 `application created`의 `cors_allow_origins`에서 확인한다.

**정책 (origin 외에는 고정값).**

```
allow_origins       DASK_CORS_ALLOW_ORIGINS만. "*"와 regex는 쓰지 않는다
allow_methods       GET, POST, DELETE       route가 응답하는 method 전부(api-specification §4). OPTIONS는 preflight 자체
allow_headers       Content-Type, X-Owner-Id 계약이 정의한 요청 header 전부(§3.1, §3.3)
expose_headers      X-Request-ID            없으면 브라우저 코드가 성공 응답의 §3.2 id를 읽을 수 없다
allow_credentials   false                   cookie·인증이 없고, X-Owner-Id는 credential이 아닌 일반 header다
max_age             600 (Starlette 기본값)   근거 없는 값을 새로 정하지 않는다
```

**Middleware 순서.** CORS middleware는 `RequestCorrelationMiddleware` **안쪽**에 둔다. preflight는 CORS middleware가 직접 응답하지만, 그 응답도 correlation을 지나 나가므로 서버가 생성한 `X-Request-ID`가 붙고 access log에 남는다(NFR-O01). 허용된 preflight와 거부된 preflight 모두 해당한다.

**CORS는 서버 보호 수단이 아니다.** 브라우저가 page의 응답 읽기를 허용할지만 결정한다. 비브라우저 caller는 원래 막히지 않고, 허용되지 않은 origin의 실제 요청도 서버는 처리한다(응답에 허용 header가 없을 뿐이다). CORS는 앱 전체에 적용되므로 허용 origin은 Document API도 호출할 수 있다. 이는 새로운 노출이 아니다 — Document API는 원래 누구나 호출할 수 있고, 공개 배포 전 보호(api-specification A7)가 여전히 선결 조건이다.

## 2.15 Reranker — production `HYBRID_RERANK` (M4-6, provisional)

계약(port는 passage별 score만, 정렬·tie-break·truncation은 `RetrievalService`, 최종 stage score)은 System-Architecture §22.1이 소유한다. 이 절은 M4-6 구현 선택만 기록한다. **품질 결론은 없다.** 모델은 M4-5 smoke로 고른 후보이며(`docs/evaluation/m4-5-reranker-candidate-selection.md` §14), Dense / Hybrid / Hybrid+Rerank 비교는 M4-7 benchmark가 측정했고, production default 채택은 ADR-004(M4-8)가 `DENSE`로 결정했다. 이 mode는 삭제되지 않은 available mode이며 `DASK_RETRIEVAL_MODE=HYBRID_RERANK`로 명시해야만 쓰인다.

**Adapter.** `dask.infrastructure.reranking.transformers_bge.TransformersBgeReranker` (`RerankerPort`).

```
model        BAAI/bge-reranker-v2-m3
revision     953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e   full SHA, adapter 상수
class        AutoTokenizer (fast) + AutoModelForSequenceClassification
             (XLMRobertaForSequenceClassification, num_labels 1), trust_remote_code=False
device       cuda      CPU fallback 없음
dtype        float16   명시(`dtype=`). checkpoint는 float32로 저장되어 있다
input        [query, representative passage] pair. title·document_id·날짜·instruction 없음
batch        call당 1 batch(query 1 × passage N), padding=longest
score        raw logit(`logits[:, 0]`), sigmoid·정규화 없음, Python float
max length   query+passage pair 2048 tokens, hard budget. truncation 없음
             tensor 생성 전 preflight에서 확인 → 초과 pair는 SystemFailure
```

- model·revision·device·dtype는 설정이 아니다. M4-5 선정값과 그 측정 조건이며, 바꾸려면 새 선정 근거가 필요하다. 설정은 snapshot 위치뿐이다: `DASK_RERANKER_CACHE_DIR`, `DASK_RERANKER_LOCAL_FILES_ONLY`(embedding의 두 설정과 같은 역할). `HF_HUB_OFFLINE`은 Hub client가 그대로 따른다.
- load는 embedding adapter와 같다. `snapshot_download(revision=…)`로 pinned snapshot 경로를 찾고, 경로 이름이 revision인지 확인한 뒤 그 경로에서 load한다. load 직후 fast tokenizer, architecture, `num_labels == 1`, 모든 parameter가 float16인지 확인한다. 하나라도 다르면 기동 실패다.
- **sequence budget 2048.** M4-5의 cap이다(M4-5는 2048에서 truncation했고 잘린 pair가 0건임을 assert했다). 그 값을 hard budget으로 쓰므로 M4-5가 본 입력은 모두 같은 encoding이고, evidence에 없는 잘린 text를 채점하는 일이 없다. C0 passage(≤ 800자)는 snapshot tokenizer로 pilot corpus 최대 406 tokens, adversarial 문자열에서도 대략 글자당 1 token 이하였다(NFKC가 늘리는 문자는 예외이며 같은 검사로 걸린다).
- **두 개의 한도는 다른 계약이다.** 검사 순서는 다음과 같다.

  ```
  1. API boundary   query ≤ 1000 code points (api-specification §4.3)
                    초과 → 400 INVALID_REQUEST. retrieval 전, 모든 mode 공통, 모델과 무관
  2. adapter preflight (HYBRID_RERANK, tensor 생성 전)
       a. query만 tokenize(special token 없이) + pair special token 수
          (`num_special_tokens_to_add(pair=True)`) > 2048 → 거부
          긴 query를 passage마다 복제하기 전에 끝난다
       b. 모든 pair를 token list로 encode(return_tensors·padding·truncation 없음)
          가장 긴 pair > 2048 → 거부
  3. tensorization  모든 pair가 맞을 때만 padded tensor batch → model forward
                    padding 폭이 preflight의 최장 길이와 다르면 거부
  ```

  1000 code points는 BGE 한도에서 나온 값이 아니며 2048을 보장하지도 않는다. 일반 문자는 code point당 약 1 token 이하이므로 1000 code points query와 C0 passage(≤ 약 806 tokens, special 포함)의 pair는 2048 안에 든다. 반면 NFKC가 늘리는 호환 문자(U+FDFA는 18자, 4 tokens)는 상한 안에서도 2048을 넘을 수 있고, 그 경우는 2의 preflight가 잡는다.
- **동시성.** Chat handler가 thread pool에서 실행되므로 adapter 하나를 여러 thread가 부른다. fast tokenizer는 padding 설정을 공유 native 객체에 쓰고 GPU forward는 어차피 하나씩 실행되므로, `score()`는 instance lock 안에서 tokenize와 forward를 한다. model mode·device·tokenizer는 생성 후 바꾸지 않는다(`eval()` + `torch.inference_mode()`).

**Production `HYBRID_RERANK`.** `DASK_RETRIEVAL_MODE=HYBRID_RERANK`로 기동한다.

```
build_stack(HYBRID_RERANK)
  HYBRID와 같은 index pair / reader / RRF / candidate_depth
  build_reranker(settings) → TransformersBgeReranker.load()   embedding보다 먼저
  RetrievalService(hybrid=HybridComponents(depth=20, reranker=…))
query → embed → dense ∥ BM25 (depth 20) → RRF → 대표 passage
      → RerankerPort.score(query, 대표 passages) → score desc, 동률은 fused 순서 → top_k
```

- reranker는 이 mode에서만 생성된다. DENSE와 HYBRID는 reranker를 만들지도 load하지도 않는다. 다른 mode에 reranker를 주입하면 무시하지 않고 거부한다.
- `create_app` 단독(기본 composition)은 retrieval을 조립하지 않으므로 HYBRID와 마찬가지로 reranker를 load하지 않는다. retrieval을 조립하는 `build_stack` / `build_chat_runtime` / `create_openai_app`에서 load가 실패하면 기동이 실패한다. HYBRID나 DENSE로 바뀌어 실행되는 경로는 없다.
- `retrieval_score` = reranker raw logit. RRF score·cosine과 calibrate되지 않았고 mode 간에 비교하지 않는다. external API는 score를 노출하지 않는다.
- 정렬은 `RetrievalService`가 한다. key는 `(-score, fused 위치)`이므로 정확한 동률은 fused 순서를 유지한다. `document_id` 사전순 tie-break는 없다.

**실패 경계.** 아래는 모두 `SystemFailure(EXTERNAL_PROVIDER)`이며 예외 type 이름만 남긴다(NFR-S05): runtime import, CUDA 없음, snapshot 미존재(offline cache에 pinned revision 없음), load 실패, identity 불일치, tokenizer 오류, token budget 초과, inference 오류(CUDA OOM 포함), logits shape ≠ `(N, 1)`, 실수가 아니거나 유한하지 않은 score. adapter를 통과한 score도 `RetrievalService`가 개수와 유한성을 다시 검사한다. 어떤 실패도 fused 순서나 빈 결과로 바뀌지 않는다.

**Forward pass timeout은 없다.** embedding과 같은 이유다(§4.1).

---

# 3. Service `top_k`

F-006은 `top_k` 값을 Open Decision으로 두고, canonical 문서에 service 값이 없다.

benchmark의 `K = {1, 3, 5}`는 retrieval-benchmark-plan §3.1이 소유하는 **protocol 값**이며 production default로 자동 승계하지 않는다. 두 값은 ownership이 다르다.

application의 처리:

```
A. 호출자가 요청 단위로 top_k를 전달할 수 있다.
B. 전달하지 않으면 application config의 provisional default를 쓴다.
```

여기서 "호출자"는 **in-process caller**다. `top_k`는 external API 파라미터가 아니며(`api-specification.md` §4.3), `ChatRequest`가 `extra="forbid"`이므로 `top_k`를 담은 요청은 400으로 거부된다. 조용히 무시하면 caller가 검색 폭을 바꿨다고 믿는 동안 service는 설정된 기본값을 쓰게 된다.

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
conversation store 실패   System Failure (component = DATABASE)
generation 미설정         System Failure (component = LLM)
generation timeout       System Failure (component = LLM)
provider 4xx/5xx         System Failure (component = LLM)
truncated / refusal      System Failure (component = LLM)
malformed LLM 출력        System Failure (component = LLM)
없는 evidence_id 인용     System Failure (component = LLM)
잘못된 top_k             RequestError (경계에서 거부)
conversation 없음         RequestError (ConversationNotFound)
owner 불일치             RequestError (ConversationAccessDenied)
ready + 검색 결과 없음    정상 RetrievalResult (evidence 없음)
근거 부족 판정            정상 ResponseResult (INSUFFICIENT_EVIDENCE)
```

`ConversationNotFound` / `ConversationAccessDenied`는 §31의 네 번째 종류가 아니라 **Request Error**다. 외부 error code(`api-specification.md` §7.2)는 그 위에 얹힌 transport-level 세분화이며 §31 분류를 대체하지 않는다.

**generation 미설정은 domain result가 아니다.** §42가 provider를 미결정으로 두므로 `LLMPort` 없이 기동한 배포는 정상적으로 존재할 수 있다. 이는 운영 상태이며, `INSUFFICIENT_EVIDENCE`로 바꾸면 Invariant 19 위반이고 4xx로 바꾸면 운영자의 설정을 caller 탓으로 돌리는 것이다.

generation 경로는 `EXTERNAL_PROVIDER`가 아니라 `FailedComponent.LLM`으로 귀속한다. §31이 "LLM Timeout"을 독립된 System Failure 원인으로 열거하고, `LLMPort` 계약이 이 mapping을 고정하며, §32가 generation 실패를 embedding provider 실패와 구분할 수 있어야 하기 때문이다.

**provider 거절(refusal)은 근거 부족이 아니다.** 학교 문서에 답이 있는지에 대해 아무것도 말해주지 않으므로 `INSUFFICIENT_EVIDENCE`로 바꾸지 않는다.

adapter 경계를 넘어 raw `torch` / `transformers` / tokenizer 예외가 새지 않는다. 새면 §32 failure attribution이 어느 component가 실패했는지 말할 수 없게 된다.

## 4.1 Timeout (NFR-R02)

```
parser subprocess        bounded (설정값, 기본 120s) → PARSER_TIMEOUT
embedding snapshot 해석   Hub client의 network timeout에 의해 bounded
embedding forward pass   in-process로 bound 불가 (아래 참조)
```

timeout 값 자체는 NFR-R02가 benchmark 이후로 미루므로, 기본값은 측정된 budget이 아니라 "무한 대기를 막는 상한"이다. 값은 **finite positive**만 허용한다 — `None`과 infinity는 무한 대기를 만들고, NaN/infinity는 `subprocess.run`에 도달해 변환 실패(ValueError/OverflowError)로 터지기 때문이다. 즉 unbounded wait를 설정할 방법이 존재하지 않는다. `PARSER_TIMEOUT`은 P0에 없는 코드다 — P0는 기다리는 호출자가 없는 batch이기 때문이다. 별도 코드로 둔 이유는 "hang한 도구"와 "실행 후 실패한 도구"를 구분하기 위해서다.

단일 forward pass는 호출 스레드에서 취소할 수 없다. torch가 취소 수단을 제공하지 않는다. adapter는 bound할 수 있는 것(`max_length`를 통한 입력 크기)만 bound하고, bound할 수 없는 것을 bound한 척하지 않는다. wall-clock 강제는 process/request 수준 cancellation이 필요하고 Phase 1에 owner가 없다. §5 known limitation으로 기록한다.

**empty retrieval과 `INSUFFICIENT_EVIDENCE`의 관계**는 §2.4가 잠정 결정했다. empty retrieval 자체는 여전히 정상 `RetrievalResult`이며, 그것을 `INSUFFICIENT`로 판정하는 것은 retrieval이 아니라 분리된 Evidence Sufficiency 단계다.

## 4.2 Generation timeout (NFR-R02)

```
provider 호출  bounded (설정값, 기본 60s) → System Failure (LLM)
retry         없음. 따라서 대기 상한이 곧 timeout이다
```

parser timeout과 같이 **finite positive**만 허용한다 — `None`과 infinity는 무한 대기를 만든다. 값 자체는 측정된 budget이 아니라 무한 대기를 막는 상한이다.

---

# 5. Known limitations

- **Index는 프로세스 메모리에만 존재한다.** 재시작하면 사라진다. `create_openai_app`은 기동할 때마다 `DASK_CORPUS_MANIFEST_PATH`의 corpus를 production path로 다시 indexing한 뒤 `mark_ready()`한다(§2.10). 따라서 기동 시간은 corpus 크기에 비례한다. persistence는 ADR-003 결정 영역이므로 여기서 임의로 도입하지 않는다. readiness gate 덕분에 재시작 직후 검색은 빈 결과가 아니라 System Failure로 관측된다.
- **Embedding forward pass에 wall-clock timeout이 없다.** torch가 in-process cancellation을 제공하지 않는다 (§4.1). reranker forward pass도 같다(§2.15).
- **`HYBRID_RERANK`에서 극단적 query는 System Failure일 수 있다.** 1000 code points를 넘는 query는 API가 400으로 거부한다. 상한 안이어도 NFKC가 크게 늘리는 호환 문자로 채운 query는 BGE pair 한도 2048을 넘을 수 있고, adapter가 tensor 생성 전에 `SystemFailure(EXTERNAL_PROVIDER)`로 거부한다(§2.15). DENSE의 Kanana 한도(8192)에서도 같은 분류다.
- **Embedding vector는 Stage 2와 bit-identical하지 않다.** runtime이 다르기 때문이며, 실측 차이는 float32 1 ULP 수준이고 ranking은 일치한다 (§2.1.1).
- **Embedding은 batch-one으로 수행한다.** Stage 1/2가 한 번에 한 텍스트씩 인코딩했고, padding batch는 pooling 산술을 바꾼다. indexing throughput을 비용으로 지불하고 비교 가능성을 얻는다.
- **`academic-calendar-2026-0409` / `-0618`의 shared chunk.** 19 chunk 중 16개가 byte-identical이라 exact document-score tie가 발생하고, tie-break는 `document_id` lexical ascending이다(ADR-001 §5.1, retrieval-benchmark-plan §3.1.1). 이 규칙은 결정적이지만 의미적으로 중립적이지 않다 — 오래된 revision이 먼저 온다. M2-3은 이 동작을 **수정하지 않고 regression test로 고정**한다. 바꾸려면 owner 문서의 결정이 필요하다. *(ADR-009: `DASK_CORPUS_ACTIVE_ONLY=true`인 서빙에서는 superseded 문서가 index에 없으므로 이 tie가 생기지 않는다. 기본값(false)과 벤치마크·평가 경로에서는 위 동작이 그대로다.)*
- **HWP physical page가 없다.** P0의 ParaText stream에는 물리 페이지가 관측되지 않으므로 HWP chunk의 location은 `BodyText/Section{n}`이다. 페이지를 추정해 넣지 않는다.
- **`HTML` 문서는 indexing할 수 없다.** 어떤 parser도 지원하지 않는다. corpus에서 제거되는 것이 아니라 이 경로에서 색인되지 않을 뿐이다. (`HWPX`는 ADR-012 이후 indexing할 수 있다. 다만 **업로드**는 여전히 PDF/HWP만 받는다 — `api-specification.md` §4.4.)
- **Evidence Sufficiency는 관련성을 판정하지 않는다.** 무관한 chunk가 검색되면 `SUFFICIENT`다(§2.4의 알려진 비용). 실제 크기는 F-012가 측정하며, threshold나 judge는 F-009 ADR의 결정이다.
- **Generation 품질은 측정하지 않았다.** 이 slice에는 generation benchmark, LLM-as-Judge, faithfulness/groundedness 수치가 없다. F-012 / NFR-AI01이 소유하며, service 경로에서 지표를 재계산하면 소유자 없는 두 번째 점수원이 생긴다.
- **real-provider smoke는 기본 실행되지 않는다.** 실제 비용과 credential이 필요하므로 `DASK_SMOKE_GENERATION=1`에서만 실행되고, 구조만 확인하며 답변 품질을 주장하지 않는다. 기본 경로는 fake provider를 쓰는 결정적 integration test다.
- **zero-citation grounded answer는 거부된다.** §30이 `GROUNDED_ANSWER >= 1`을 확정했으므로 이제는 결정된 규칙의 구현이다(§2.7.1). 다만 generation abstention 표현은 여전히 미결정이므로, 모델이 근거를 찾지 못했다고 답하려 해도 System Failure가 된다.
- **Conversation은 프로세스 메모리에만 존재한다.** 재시작하면 모든 대화와 **Message 기록(`GET …/messages`), 저장된 답변 결과 전체**가 사라진다(§2.8). client는 `CONVERSATION_NOT_FOUND`만 관측한다.
- **Chat idempotency는 process 수명 동안만 보장된다.** turn 기록이 conversation과 같은 in-process 저장소에 있다(§2.8.2). 재시작 후 같은 turn_id는 replay가 아니라 `CONVERSATION_NOT_FOUND`다 — 중복 생성은 없지만 응답 복구도 없다. 영속 저장소 결정(§42)이 `(conversation_id, turn_id)` 유일성을 이어받아야 한다.
- **PROCESSING은 그 요청의 수명 동안만 존재한다.** 모든 예외 경로가 FAILED로 되돌리고, process가 죽으면 저장소도 함께 사라지므로 영원히 PROCESSING으로 남는 turn은 이 구현에서 생기지 않는다. 영속 저장소에서는 그렇지 않으므로(crash 후 PROCESSING 잔존) lease / timeout이 필요하며, 그것은 영속 저장소 결정의 범위다. **PostgreSQL 저장소(ADR-016)에서는 이 서술이 해제 호출이 성공하는 경우에만 참이며, 그 밖의 경우(프로세스 사망, 산 채로의 저장소 장애)는 ADR-017이 정한 단일 인스턴스 락 · 시작 시 복구 · 운영자 도구로 다룬다(§2.8.2 끝).**
- **`POST /api/v1/conversations`는 재전송 시 빈 conversation을 하나 더 만든다.** NFR-R03의 중복 방지가 아직 적용되지 않은 유일한 생성 요청이다(`api-specification.md` §10 A12). search index가 이미 같은 성질이므로 배포 모델은 바뀌지 않지만, "대화가 저장되었다"는 RDB 결정이 내려지기 전까지 "이 프로세스가 살아 있는 동안"을 뜻한다. persistence는 §42 결정 영역이므로 여기서 임의로 도입하지 않는다.
- **후속 질문의 Context는 직전 1개 exchange다(§2.9).** 두 exchange 이상 떨어진 참조("아까 처음 물어본 거")는 해석되지 않을 수 있다. 값은 설정으로 바꿀 수 있지만 multi-turn 평가가 없어 어떤 값이 나은지 측정되지 않았다.
- **Case B / C 판정 품질은 측정되지 않았다.** contextualization은 LLM 판정이며, 결정적 test는 fake provider로 계약(흐름·검증·관측)만 확인한다. 판정 정확도와 재작성 품질의 수치는 없다.
- **후속 질문은 provider 호출이 2회다.** contextualization + generation. 첫 질문은 1회.
- **Conversation 삭제는 영구적이고 되돌릴 수 없다.** tombstone이 없으므로 "삭제됨"과 "존재한 적 없음"은 같은 404다(api-specification.md §4.7). in-memory store이므로 재시작해도 어차피 사라진다(§2.8).
- **`X-Owner-Id`는 인증이 아니다.** caller가 보내는 논리 식별자이며 위·변조 방지는 Phase 1 AC가 아니다(NFR-S02). owner가 다른 요청에 403을 돌려주므로 소유자가 아닌 caller도 해당 `conversation_id`의 존재를 알 수 있다 — NFR-S02가 Phase 1 ownership을 논리적 격리로 한정했기에 허용되는 결과이며, 인증 도입 시 재검토 대상이다(`api-specification.md` §3.1).
- **결과를 사용자에게 줄 수 없는 turn은 답변 없이 끝난다(2026-09-29 변경).** 이전에는 response mapping 실패가 Assistant Message 저장 뒤에 일어나 "전달되지 않은 답변이 history에 남는" 경로가 있었다. 이제 외부 표시 결정은 저장 전 projection에서 일어나므로(§2.8.1), 그런 turn은 500이고 User Message만 남는다 — 다른 AI 실행 실패와 같은 상태이며 다음 질문의 Context에 들어가지 않는다. 현재 도달 불가능하다(미결정 location type을 parser가 만들지 않고, C0 chunk는 `EXCERPT_MAX`를 넘지 않는다).
- **HTML citation location이 없다.** parser가 없어 관측된 anchor가 없다. (HWPX는 ADR-012 §3.4로 결정했다: HWP처럼 `null`이다.) `AssistantResult` projection은 알 수 없는 `SourceLocation` 타입을 `null`로 넘기지 않고 **거부**한다 — `null`은 "외부 위치를 알 수 없다"는 주장인데, 실제로는 "외부 표현을 결정하지 않았다"이기 때문이다.
- **excerpt는 chunk 단위다.** 인용된 evidence chunk 전체를 보여주며, 모델이 그 안에서 실제로 사용한 문장을 가리키지 않는다(`api-specification.md` §6.4). C0가 고정 길이로 자르므로 excerpt의 앞뒤는 문장 중간일 수 있다.
- **Message 기록에 pagination이 없다.** 한 Conversation의 모든 Message와 각 답변의 excerpt(citation당 최대 800 code point)를 한 응답으로 돌려준다. 소수 사용자 전제에서만 적절하다.
- **generation provider/model이 결정되지 않아 기본 stack은 generation을 수행하지 않는다.** `build_stack`에 `LLMPort`를 주입하지 않으면 `pipeline`이 `None`이다(§2.5). 색인·검색은 영향을 받지 않는다.
- **real-provider smoke는 credential이 있는 환경에서만 실행된다.** 2026-09-21에 OpenAI로 1회 수행해 전체 경로를 확인했다(§2.5.4). 기본 test 실행은 credential·network 없이 통과하며, real smoke는 `DASK_SMOKE_GENERATION=1`에서만 동작한다.
- **generation 품질은 측정하지 않았다.** §2.5.4의 관측 2건은 실제 품질 위험을 보여주지만 수치가 아니며, F-012가 지표·목표값·판정을 소유한다.
- **업로드한 문서는 재시작하면 사라진다.** registry와 index가 모두 process memory에 있다(§2.11). 기동 시 다시 적재되는 것은 `DASK_CORPUS_MANIFEST_PATH`의 corpus뿐이며, API로 등록한 문서는 다시 업로드해야 한다. 원본 bytes도 보존하지 않는다. persistence는 §42 / ADR-003 결정 영역이다.
- **publication 원자성은 in-process 구현의 성질이다.** registry와 index가 같은 process의 `PublicationCell`을 공유하기 때문에 성립한다. 둘 중 하나가 외부 저장소(RDB, vector DB)로 바뀌면 단일 대입이라는 visibility 지점이 사라지므로 publication 설계를 다시 해야 한다(T15).
- **writer는 모두 cell의 한 lock으로 직렬화된다.** 문서 등록의 publication(index 세대 조립 = 전체 matrix 복사 포함)이 도는 동안 다른 publication은 대기한다. reserve와 reader는 대기하지 않는다. parse·embed는 lock 밖에서 수행된다.
- **coupling 보장은 이 process의 cell 안에서만 성립한다.** Python에서 private 속성(`_current` 등)을 직접 바꾸는 코드는 막을 수 없다. 보장하는 범위는 public API(`index()`, `index_document`, `bootstrap_index`, `transaction`, publisher)를 통한 모든 write다.
- **standalone index는 registry와 무관하다.** `build_stack`만으로 만든 index에 `index_document`로 넣은 문서는 registry에 없다. runtime(`build_chat_runtime`)은 항상 결합하므로 serving process에는 해당하지 않는다.
- **HWP 판정은 signature 검사다.** CFB를 parse하지 않는다(§2.11). 오탐은 parser가 거부하므로 색인되지 않지만 415가 아니라 500으로 관측된다.
- **Chat 요청은 worker thread 하나를 점유한다.** embedding과 provider 호출이 동기식이므로 Chat handler는 plain `def`로 thread pool에서 실행된다. event loop는 막지 않으므로 같은 Conversation의 DELETE가 LLM 호출 중에도 처리된다(api-specification.md §4.7). 대신 동시 Chat 수는 thread pool 크기로 제한된다.
- **등록 중인 요청은 worker thread 하나를 점유한다.** 동기식 계약(api-specification §4.4)이므로 parse·embed 시간 동안 thread pool 하나가 묶인다. event loop는 막지 않는다.
- **Document API는 Public Student Pilot에서 ADMIN_ONLY다.** M5-3-5 application은
  ADR-007의 environment-backed bearer guard를 parser/embedding 전에 적용한다.
  `X-Owner-Id`는 여전히 받지 않으며 admin credential이 아니다. Uploaded file content는
  ADR-008의 10 MiB streaming hard cap을 적용한다.
- **미처리 예외의 500에는 CORS header가 없다.** Starlette는 catch-all `Exception` handler를 가장 바깥의 `ServerErrorMiddleware`에서 실행하므로, 그 응답은 CORS middleware를 거치지 않는다. 그래서 cross-origin 브라우저는 이 500을 CORS/network 오류로 보고 body의 `request_id`를 읽지 못한다(`X-Request-ID` header 자체는 handler가 붙인다). `SystemFailure` 등 등록된 예외는 안쪽에서 처리되므로 해당하지 않는다. CORS 정책을 exception handler에 중복 구현하지 않기 위해 의도적으로 고치지 않았다(§2.14).

---

# 6. 이 slice에 없는 것

```
student authentication (JWT / OAuth)      후속. X-Owner-Id는 인증이 아니다
pagination                                계약상 부재
Conversation updated_at / soft delete     계약상 부재 (api-specification.md §9)
inline citation marker                    계약상 부재 (api-specification.md §10 A8)
X-Owner-Id 형식 검증                        계약상 부재
Document 목록 / 삭제 / 수정 API             계약상 부재 (api-specification.md §4)
Document API Pilot 관리자 보호              ADR-007 shared bearer로 구현
Relational Database                       Open Decision (§42). §2.8은 잠정 구현
Conversation summary / token budget       System-Architecture §42.2가 채택하지 않음
multi-turn 평가 / contextualization 품질 측정 F-011 / F-012 (미작성)
Streaming (SSE / WebSocket)               미확정 (PRD §5.1)
HTML citation location                    미확정 (§24). HWPX는 ADR-012로 결정
generation abstention 표현                 미확정 (§30 / F-007 / F-008)
Generation Evaluation / LLM-as-Judge      F-012
Reranker 채택 여부 (Dense / Hybrid / +Rerank)  결정됨: production default = DENSE (ADR-004, M4-8). Hybrid·Rerank는 available mode
ANN                                       Phase 2 이후
Dense vs Hybrid benchmark, RRF k·depth 측정  Phase 2 M4-4 (§2.13 값은 provisional)
query 길이 상한 재검토                       api-specification §10 A13 (현재 1000 code points)
Local LLM Serving                         Phase 3
```

M2-5에서 닫힌 것:

```
external Citation API schema              api-specification.md §6 (T8)
GROUNDED_ANSWER 최소 citation cardinality  System-Architecture §30 (T9 부분)
Client ↔ Backend transport / error 계약    api-specification.md §2, §7
Conversation / message persistence        §2.8 (잠정 구현, 제품 미선택)
POST /chat                                api-specification.md §4.3
POST / GET /documents                     api-specification.md §4.4 / §4.5, §2.11 (registry 잠정 구현)
```

M2 Conversation 완성에서 닫힌 것:

```
F-003 Conversation Context 선택 전략       System-Architecture §42.2 (T12)
§34 Case B / C contextualization          System-Architecture §42.2, §2.9
GET /conversations, DELETE /conversations/{id}   api-specification.md §4.6 / §4.7
```

FE 정렬(2026-09-29)에서 닫힌 것:

```
GET /conversations/{id}/messages          api-specification.md §4.8, §2.8.1
Chat logical turn / 재전송 (NFR-R03)        api-specification.md §4.3.1, §2.8.2
Conversation title                        api-specification.md §4.9, §2.8.1
External Citation v1.1 (excerpt, 순서)     api-specification.md §6.1 / §6.4 / §6.5
AssistantResult 책임 분리                   System-Architecture §6 / §26 / §33
```

---

# 7. Revisit Triggers

```
T1. ADR-001이 Accepted되어 embedding이 확정됨
    → **발화 (2026-09-26, ADR-001 §6.2)**: Kanana `32c1bcca…` 채택. 현재 baseline과 동일하므로 변경 없음
T2. ADR-002가 작성되어 parser/chunking이 확정됨
    → chunking **발화 (2026-09-25, ADR-002 §4)**: C0 채택, 현재 baseline과 동일하므로 변경 없음. parser는 미발화
T3. ADR-003이 Accepted되어 search store가 확정됨
T4. F-009 Evidence Sufficiency ADR이 판정 알고리즘을 확정함 (§2.4 대체, top_k 요구 재검토)
T5. corpus 규모가 in-memory exact search 가정을 깸
T6. LLM Provider ADR이 작성되어 provider/model이 확정됨 (§2.5 대체, 기본 composition 주입 가능)
T7. F-012 결과가 grounded prompt 개선을 요구함 (새 prompt version)
T8. ~~F-008 데이터 명세가 external citation schema를 확정함~~ **발화 (2026-09-23)** → api-specification.md §6
T9. §30 / F-007 / F-008이 GROUNDED_ANSWER 최소 citation cardinality와 abstention 표현을 확정함
    → cardinality **발화 (2026-09-23, §30)**. abstention 표현은 미발화 (§2.7.1)
T10. structured output을 채택하기로 결정함 — Phase 3 local serving도 만족시킬 수 있는지 함께 판단해야 한다 (§2.5.1)
T11. Relational Database ADR이 작성되어 conversation store가 확정됨 (§2.8 대체)
T12. ~~F-003이 Conversation Context 선택 전략을 확정함~~ **발화 (2026-09-24)** → System-Architecture §42.2, §2.9 (UC-002 경로 활성화)
T13. authentication이 도입되어 X-Owner-Id가 verified identity로 대체됨 (api-specification.md §3.1)
T14. Document API를 공개 배포함 — 관리자 보호가 먼저 필요하다 (api-specification.md §10 A7)
T15. document registry 또는 search index가 process 밖 저장소로 바뀜 — PublicationCell 단일 대입이 더는 두 store의 공통 visibility 지점이 아니므로 publication 설계 재검토 (§2.11, §5)
T16. cookie 기반 인증이 도입되거나 계약에 요청/응답 header가 추가됨 — CORS의 allow_credentials / allow_headers / expose_headers 재검토 (§2.14)
T17. IDN 도메인에서 Frontend를 서비스해야 함 — CORS origin 검증에 UTS #46 호환 처리 설계 (§2.14)
```

각 trigger가 발생하면 해당 행은 provisional에서 벗어나며, 이 문서의 표를 갱신하거나 해당 ADR로 이관한다.
