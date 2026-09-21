# M2 Service Baseline — Provisional Status

```
Status: PROVISIONAL (M2-4, Generation + Evidence Sufficiency + Citation)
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
| Evidence Sufficiency | retrieval presence 판정 | F-009 ADR | 미작성 |
| Generation provider/model | **선택하지 않음.** OpenAI adapter만 구현되어 있고, 기본 composition은 provider를 선택하지 않는다 | LLM Provider ADR | 미작성 |

앞의 네 항목은 **Accepted가 아니다.** retrieval-benchmark-plan §5.1은 ADR이 Accepted되기 전에 고정한 P0/C0/S0가 benchmark 통제값이며 production 채택이 아님을 규정한다. 이 문서는 그 원칙을 application 층위에 그대로 적용한다.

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
prompt version  grounded-ko-v1
소유 위치        src/dask/ai/generation/prompt.py
```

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

없는 `evidence_id`를 **조용히 버리지 않는다.** 버리면 답변이 말하는 근거와 citation이 어긋난 채 정상 응답으로 통과한다.

### 2.7.1 Zero-citation grounded answer — 미결정, fail-closed

`GROUNDED_ANSWER`가 citation을 하나도 갖지 않을 수 있는지는 **canonical하게 결정되어 있지 않다.**

```
§30            citations[] 라고만 정의하며 최소 개수를 말하지 않는다
UC-001 단계 7   "답변과 함께 답변의 근거가 된 출처 정보를 제공한다"
§33 sequence   GROUNDED_ANSWER + Citation
F-007 AC       답변과 사용 근거를 연결할 수 있어야 한다 (cardinality 없음)
```

M2-4는 이 의미를 선점하지 않는다. AGENTS.md §8의 fail-closed 원칙에 따라 **거부**하고, 의미 결정은 §30 / F-007 / F-008 owner에게 남긴다. 허용하는 쪽이 더 큰 결정이다 — 근거를 약속하는 type으로 근거 없는 답변이 사용자에게 도달한다.

`evidence_ids` 키 누락도 빈 배열과 같게 취급하지 않는다. 누락은 output 계약을 무시한 provider이고, 빈 배열은 모델이 의도적으로 아무것도 인용하지 않은 것이다. 둘은 다른 관측이며 둘 다 승인되지 않는다.

**이미 내려진 `SUFFICIENT` 판정은 취소하지 않는다.** §29가 판정 단계를 generation보다 앞에 두므로 generation 경로 실패가 판정을 소급 변경할 수 없다. 대신 pipeline이 **provider를 호출하기 전에 판정을 log record로 남긴다** — 실패한 execution에는 `AIExecutionResult`가 없으므로(Invariant 20), 기록하지 않으면 실제로 일어난 판정이 결과와 함께 사라지고 §32가 Evidence Decision Failure와 Generation Failure를 구분할 수 없게 된다.

**결정이 필요한 항목(M2-4가 만들지 않는다).**

```
§30 또는 F-007/F-008에서 GROUNDED_ANSWER의 최소 citation cardinality를 명시
같은 owner에서 generation abstention("근거로 답할 수 없음")의 표현 방식을 결정
```

후자가 결정되면 현재의 fail-closed 거부는 그 결정으로 대체된다.

**external API citation schema는 이 slice에서 확정하지 않는다.** §26과 F-008 Open Decision이 노출 metadata를 데이터 명세로 미루고 있으며, 그 문서는 아직 없다.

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
generation timeout       System Failure (component = LLM)
provider 4xx/5xx         System Failure (component = LLM)
truncated / refusal      System Failure (component = LLM)
malformed LLM 출력        System Failure (component = LLM)
없는 evidence_id 인용     System Failure (component = LLM)
잘못된 top_k             RequestError (경계에서 거부)
ready + 검색 결과 없음    정상 RetrievalResult (evidence 없음)
근거 부족 판정            정상 ResponseResult (INSUFFICIENT_EVIDENCE)
```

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

- **Index는 프로세스 메모리에만 존재한다.** 재시작하면 사라지고 문서를 다시 indexing한 뒤 `mark_ready()`를 다시 호출해야 한다. persistence는 ADR-003 결정 영역이므로 여기서 임의로 도입하지 않는다. readiness gate 덕분에 재시작 직후 검색은 빈 결과가 아니라 System Failure로 관측된다.
- **Embedding forward pass에 wall-clock timeout이 없다.** torch가 in-process cancellation을 제공하지 않는다 (§4.1).
- **Embedding vector는 Stage 2와 bit-identical하지 않다.** runtime이 다르기 때문이며, 실측 차이는 float32 1 ULP 수준이고 ranking은 일치한다 (§2.1.1).
- **Embedding은 batch-one으로 수행한다.** Stage 1/2가 한 번에 한 텍스트씩 인코딩했고, padding batch는 pooling 산술을 바꾼다. indexing throughput을 비용으로 지불하고 비교 가능성을 얻는다.
- **`academic-calendar-2026-0409` / `-0618`의 shared chunk.** 19 chunk 중 16개가 byte-identical이라 exact document-score tie가 발생하고, tie-break는 `document_id` lexical ascending이다(ADR-001 §5.1, retrieval-benchmark-plan §3.1.1). 이 규칙은 결정적이지만 의미적으로 중립적이지 않다 — 오래된 revision이 먼저 온다. M2-3은 이 동작을 **수정하지 않고 regression test로 고정**한다. 바꾸려면 owner 문서의 결정이 필요하다.
- **HWP physical page가 없다.** P0의 ParaText stream에는 물리 페이지가 관측되지 않으므로 HWP chunk의 location은 `BodyText/Section{n}`이다. 페이지를 추정해 넣지 않는다.
- **`HTML` / `HWPX` 문서는 indexing할 수 없다.** parser baseline이 지원하지 않는다. corpus에서 제거되는 것이 아니라 이 경로에서 색인되지 않을 뿐이다.
- **Evidence Sufficiency는 관련성을 판정하지 않는다.** 무관한 chunk가 검색되면 `SUFFICIENT`다(§2.4의 알려진 비용). 실제 크기는 F-012가 측정하며, threshold나 judge는 F-009 ADR의 결정이다.
- **Generation 품질은 측정하지 않았다.** 이 slice에는 generation benchmark, LLM-as-Judge, faithfulness/groundedness 수치가 없다. F-012 / NFR-AI01이 소유하며, service 경로에서 지표를 재계산하면 소유자 없는 두 번째 점수원이 생긴다.
- **real-provider smoke는 기본 실행되지 않는다.** 실제 비용과 credential이 필요하므로 `DASK_SMOKE_GENERATION=1`에서만 실행되고, 구조만 확인하며 답변 품질을 주장하지 않는다. 기본 경로는 fake provider를 쓰는 결정적 integration test다.
- **zero-citation grounded answer는 거부된다.** canonical 미결정 사항에 대한 fail-closed 처리이며(§2.7.1), 모델이 근거를 찾지 못했다고 답하려 해도 현재는 System Failure가 된다. 즉 "근거 부족"을 generation 단계에서 표현하는 경로가 아직 없다. owner 결정이 필요하다.
- **generation provider/model이 결정되지 않아 기본 stack은 generation을 수행하지 않는다.** `build_stack`에 `LLMPort`를 주입하지 않으면 `pipeline`이 `None`이다(§2.5). 색인·검색은 영향을 받지 않는다.
- **real-provider smoke는 credential이 있는 환경에서만 실행된다.** 2026-09-21에 OpenAI로 1회 수행해 전체 경로를 확인했다(§2.5.4). 기본 test 실행은 credential·network 없이 통과하며, real smoke는 `DASK_SMOKE_GENERATION=1`에서만 동작한다.
- **generation 품질은 측정하지 않았다.** §2.5.4의 관측 2건은 실제 품질 위험을 보여주지만 수치가 아니며, F-012가 지표·목표값·판정을 소유한다.

---

# 6. 이 slice에 없는 것

```
external Citation API schema              미확정 (§26, F-008 Open Decision)
Conversation CRUD / message persistence   후속 (M2-5)
owner_id / authentication                 후속
Relational Database                       Open Decision (§42)
HTTP Document API / POST /chat            후속 (M2-5)
Streaming                                 미확정 (PRD §5.1)
Generation Evaluation / LLM-as-Judge      F-012
Hybrid / BM25 / RRF / Reranker / ANN      Phase 2 이후
Local LLM Serving                         Phase 3
```

---

# 7. Revisit Triggers

```
T1. ADR-001이 Accepted되어 embedding이 확정됨
T2. ADR-002가 작성되어 parser/chunking이 확정됨
T3. ADR-003이 Accepted되어 search store가 확정됨
T4. F-009 Evidence Sufficiency ADR이 판정 알고리즘을 확정함 (§2.4 대체, top_k 요구 재검토)
T5. corpus 규모가 in-memory exact search 가정을 깸
T6. LLM Provider ADR이 작성되어 provider/model이 확정됨 (§2.5 대체, 기본 composition 주입 가능)
T7. F-012 결과가 grounded prompt 개선을 요구함 (새 prompt version)
T8. F-008 데이터 명세가 external citation schema를 확정함 (§2.7의 미확정 항목)
T9. §30 / F-007 / F-008이 GROUNDED_ANSWER 최소 citation cardinality와 abstention 표현을 확정함 (§2.7.1 대체)
T10. structured output을 채택하기로 결정함 — Phase 3 local serving도 만족시킬 수 있는지 함께 판단해야 한다 (§2.5.1)
```

각 trigger가 발생하면 해당 행은 provisional에서 벗어나며, 이 문서의 표를 갱신하거나 해당 ADR로 이관한다.
