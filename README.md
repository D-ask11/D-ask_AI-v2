# D-ask_AI-v2

> 학교 문서를 기반으로 신뢰할 수 있는 답변과 출처를 제공하는 AI 질의응답 시스템

## Apple Silicon 로컬 개발

Python 3.12, uv, Homebrew Bash와 Docker 엔진(예: OrbStack)을 준비한다.
[ADR-006](docs/adr/ADR-006-runtime-packaging.md)에 따라 앱과 테스트는 호스트에서 실행한다.
[Poppler 래퍼](scripts/pdftotext-22.02/README.md)는 PDF 추출에만 사용한다.

```bash
export PATH="/opt/homebrew/bin:$PATH"
uv sync --locked --all-extras --python 3.12
source .venv/bin/activate
uv pip install jsonschema==4.26.0
docker build -t dask-pdftotext:22.02.0 scripts/pdftotext-22.02
export PATH="$PWD/scripts/pdftotext-22.02:$PATH"
pdftotext -v
python -m scripts.corpus_tools validate --corpus evaluation/corpus/pilot-v0.1
python -m scripts.c0_chunker --verify-dir evaluation/chunked/pilot-v0.1/c0
python -m pytest -q
DASK_ENVIRONMENT=test python -m uvicorn --factory dask.api.app:create_app --host 127.0.0.1
```

기본 factory는 LLM과 임베딩 모델을 로드하지 않는다. 다른 터미널에서
`curl -f http://127.0.0.1:8000/health`로 프로세스 상태를 확인한다.
`jsonschema`는 평가 도구의 추가 의존성이다. 일반 `uv sync` 후에는 다시 설치해야 할 수 있다.

### Pilot 파생 데이터 복원

검증된 원본이 `evaluation/corpus/pilot-v0.1/raw/`에 있어야 한다.
위 C0 검증 전에 파생물이 누락됐다면 다음 명령을 저장소 루트에서 실행한다.
임시 경로에서도 보고서 내부의 상대 경로를 유지한다. 기존 보고서가 하나라도 다르면
복사를 중단한다. 임시 디렉터리에는 원본과 파생물이 있으므로 공유하지 않는다.

```bash
(
  set -eu
  stage=$(mktemp -d)
  echo "$stage"
  parsed=evaluation/parsed/pilot-v0.1
  chunked=evaluation/chunked/pilot-v0.1/c0
  python -m scripts.corpus_tools validate --corpus evaluation/corpus/pilot-v0.1
  mkdir -p "$stage/evaluation/corpus"
  cp -R scripts requirements-p0.lock "$stage/"
  cp -R evaluation/corpus/pilot-v0.1 "$stage/evaluation/corpus/"
  (cd "$stage" && python -m scripts.p0_parser --corpus evaluation/corpus/pilot-v0.1 &&
    python -m scripts.c0_chunker)
  cmp "$stage/$parsed/parse-report.json" "$parsed/parse-report.json"
  cmp "$stage/$chunked/chunk-report.json" "$chunked/chunk-report.json"
  for path in "$parsed/text" "$chunked/chunks"; do
    if [ ! -e "$path" ] && [ ! -L "$path" ]; then cp -R "$stage/$path" "$path"; fi
  done
  python -m scripts.c0_chunker --verify-dir "$chunked"
)
```

### 측정 범위

- macOS에서 현재 RSS는 BSD `ps`의 KiB 값을 바이트로 변환한다. Linux의
  `VmHWM` 재설정이 필요한 구간별·전체 peak는 `null`로 남긴다.
  CPU 모델은 `sysctl`로 조회하며 확인할 수 없으면 `null`이다.
- 로컬 리허설은 `os.getloadavg()`의 1분 평균을 사용한다. Linux 전용
  systemd·journald, procfs·cgroup 샘플링과 `ss` 연결 검사는 Linux에서 검증한다.
  macOS의 샘플 수 0과 `null`은 해당 관측이 없음을 뜻한다.
- MPS는 CUDA 메모리 지표를 제공하지 않는다. MPS 연산 확인으로 CUDA 벤치마크
  동등성을 판단할 수 없다. 기존 평가 실행 환경과 비교 기준은 그대로 유지한다.

## Stage 1 개발 환경

Stage 1의 protocol owner는 [Retrieval Benchmark Plan §6.1](docs/evaluation/retrieval-benchmark-plan.md#61-stage-1--cheap-screening)이다.
현재 코드는 frozen candidate config, batch-one embedding adapter, Golden query/quote 입력 구성,
in-memory health/proxy 계산, deterministic tie ordering, result serializer/validator와 모델 없는 unit test를 제공한다.
[Run Manifest Spec §10.1](docs/evaluation/run-manifest-spec.md#101-stage-1-result-contract-v1)의
계약 구현은 `scripts/stage1_results.py`다. `build_result()`에 계산 결과와 실제 environment/provenance/관찰값을
전달한 뒤 `write_result()`로 저장한다. `python -m scripts.stage1_results PATH`로 standalone 검증한다.
`scripts/stage1_runner.py`가 기존 여섯 observation을 수집하고 검증된 결과를 atomic publication으로 저장한다.
후보마다 새 process를 사용한다. 아래는 실행 방법이며 실제 모델 검증을 완료했다는 뜻은 아니다.

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv-stage1/bin/python -m scripts.stage1_screening --candidate bge-m3 --device cuda --result-path evaluation/results/example-stage1-bge-m3.json
```

실행에는 lock 환경과 exact-revision local snapshot이 필요하다. clean source revision을 권장하며,
dirty tree에서 실행하려면 tracked/untracked 변경 전체를 보존한 기존 patch를 `--dirty-patch`로 전달한다
(Run Manifest §9.1). patch는 repository-relative path이며 실제 bytes의 hash를 기록한다.
결과 파일은 덮어쓰지 않는다. 자동 retry는 없으며 exit code는 PASS=0, FAIL/실행 오류=1, BLOCKED=2다.
Stage 1 runner는 P0/C0/S0 및 Stage 2를 실행하지 않는다.

설치 대상은 CPython 3.10 / Linux x86_64다. 기존 requirements 방식에 맞춰
`requirements-stage1.in`은 직접 의존성, `requirements-stage1.lock`은 hash가 있는 transitive pin을 담는다.
시스템 Python과 분리해서 설치한다.

```bash
python3 -m venv .venv-stage1
.venv-stage1/bin/python -m pip install --require-hashes --only-binary=:all: -r requirements-stage1.lock
.venv-stage1/bin/python -m pip check

# 모델 다운로드/추론 없이 입력 및 단위 테스트 확인
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv-stage1/bin/python -m scripts.stage1_screening --check-inputs
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv-stage1/bin/python -m unittest discover -s tests -v
```

Lock 생성에 사용한 도구는 uv 0.12.9이며, 설치 시에는 uv가 필수가 아니다.
의존성 변경 작업에서만 아래 명령으로 lock을 다시 만든다. 기존 run 재현 시 재생성하지 않는다.

```bash
uv pip compile requirements-stage1.in --python-version 3.10 --python-platform x86_64-manylinux_2_28 --generate-hashes --emit-index-url --index-url https://pypi.org/simple --output-file requirements-stage1.lock
```

후보 설정의 코드 내 단일 위치는 `scripts/stage1_candidates.py`다. 실제 run의 기록은
[Run Manifest Spec §4.4](docs/evaluation/run-manifest-spec.md#44-embedding-candidate-record)가 소유한다.
`EmbeddingAdapter.from_cache()`는 **이미 확보된 exact-revision Hub snapshot만** 사용한다.
모델 다운로드, GPU 자동 fallback, dtype 자동 변경은 하지 않는다. Kanana는 snapshot 내부의
weights/tokenizer/custom code를 함께 사용하며 tokenizer에는 `main`을 전달하지 않는다.

`screen_in_memory()`의 반환값은 unit test용 계산 결과이며 canonical benchmark result가 아니다.
실제 후보의 PASS 증거는 runner가 실제 호출 후 저장한 검증된 artifact다. Fake adapter test는 실제 후보 판정이 아니다.
같은 결과 object는 같은 bytes/SHA로 직렬화되지만, 실행마다 observation 값이 달라지면 SHA도 달라진다. Model-free test가 skip되면
전체 embedding 테스트 통과로 해석하지 말고 위 lock 환경에서 다시 실행한다.

## P0 baseline parser 개발 환경

`P0`의 존재·역할 owner는 [Retrieval Benchmark Plan §4.1/§5](docs/evaluation/retrieval-benchmark-plan.md#5-baseline-controls-p0--c0--s0)이고,
실제 값의 기록 형식은 [Run Manifest Spec §4.3](docs/evaluation/run-manifest-spec.md#43-component-record)이 소유한다.
아래 구성은 Stage 2 실험 통제를 위한 **잠정 frozen baseline**이며 production parser 채택이 아니다(§5.1).

```text
PDF   Poppler 22.02.0  pdftotext -layout
HWP   pyhwp 0.1b15     hwp5proc models --json / BodyText/Section{n} / ParaText
```

구현은 `scripts/p0_parser.py`다. corpus manifest의 모든 document를 시도하고
document별 `parse_status`, text identity(sha256/bytes), PDF page boundary,
HWP section boundary를 담은 parse report를 만든다. 추출 텍스트는 정규화하지 않고
표를 재구성하지 않으며, HWP physical page는 만들지 않는다. `validate()`가 이를 거부한다.
document eligibility 자체는 계산하지 않는다. 이 report는 Benchmark Plan §4.1이
eligibility를 계산할 때 쓰는 `parse_status`만 제공하고, corpus manifest에는 아무것도 쓰지 않는다
(corpus-manifest-spec §6.2/§6.3, M8).

```bash
.venv-p0/bin/python -m scripts.p0_parser --corpus evaluation/corpus/pilot-v0.1
```

기본 출력 위치는 `evaluation/parsed/<corpus_version>/`이며 `parse-report.json`과
`text/<document_id>.txt`를 만든다. 기존 출력은 덮어쓰지 않으며 교체하려면 `--force`를 준다.
`--repeat`은 document마다 반복 추출하여 byte identity를 확인하고 최소값은 2다.
차이가 나면 해당 document는 `NON_DETERMINISTIC_OUTPUT`으로 실패한다.
exit code는 전체 성공=0, document 실패 또는 실행 오류=1이다.
추출 텍스트는 원본 문서의 파생물이므로 `raw/`와 마찬가지로 버전 관리에서 제외한다.
`parse-report.json`은 P0 config hash, corpus/text hash와 성공 상태·boundary provenance를 보존하는
검증 evidence로 Git에 추적한다. HWP의 실제 BodyText section 열거와 numeric index 오름차순,
section 사이 newline 연결도 frozen config identity에 포함한다.

`text/` 출력은 그대로 Golden quote 진단 입력으로 쓸 수 있다. 이는 진단일 뿐이며
quote에 맞추어 parser 출력을 고치지 않는다.

```bash
python3 -m scripts.golden_tools --dataset evaluation/datasets/golden-v1.jsonl \
  --corpus evaluation/corpus/pilot-v0.1 \
  --source-text-dir evaluation/parsed/pilot-v0.1/text
```

### 의존성

Poppler는 시스템 패키지이므로 lock으로 해결하지 않고 실행 시 version을 단언한다.
다른 version이면 document를 하나도 파싱하지 않고 실패한다.

```bash
sudo apt-get install poppler-utils   # 22.02.0-2ubuntu0.13 on Ubuntu 22.04
```

HWP 쪽은 Stage 1과 같은 방식으로 `requirements-p0.in`이 직접 의존성,
`requirements-p0.lock`이 hash가 있는 transitive pin을 담는다. Stage 1 환경은 바꾸지 않으며
별도 venv에 설치한다. 두 lock이 공유하는 `jsonschema`와 `six`는 같은 version으로 고정되어 있다.

```bash
python3 -m venv .venv-p0
.venv-p0/bin/python -m pip install --require-hashes -r requirements-p0.lock
.venv-p0/bin/python -m pip check
.venv-p0/bin/python -m unittest tests.test_p0_parser -v
```

pyhwp 0.1b15는 wheel을 제공하지 않으므로 Stage 1과 달리 `--only-binary=:all:`을 쓰지 않는다.
sdist는 lock의 hash로 고정된다. 또한 pyhwp는 필요한 `six`를 선언하지 않으므로 직접 pin한다.
`hwp5proc`에는 `__main__` guard가 없어서 console entry point를 pyhwp가 설치된 interpreter의
child process로 호출한다. 기본값은 실행 중인 interpreter이며 `--hwp-python`으로 바꾼다.

> **환경 구분.** 위 `.venv-p0`(CPython 3.10, `requirements-p0.lock`)는 frozen M1/Phase 2 평가 runner와
> `scripts/p0_parser.py`가 재현에 쓰는 **historical evaluation 환경**이며 바뀌지 않는다.
> application/production runtime은 별도 환경 없이 Python 3.12 단일 venv에 같은 pyhwp 0.1b15를 설치한다
> (`uv sync --extra hwp-parser`, [ADR-006](docs/adr/ADR-006-runtime-packaging.md) §3.3/§7.3).

lock 재생성은 의존성 변경 작업에서만 수행한다.

```bash
uv pip compile requirements-p0.in --python-version 3.10 --python-platform x86_64-manylinux_2_28 --generate-hashes --emit-index-url --index-url https://pypi.org/simple --output-file requirements-p0.lock
```

`tests/test_p0_parser.py`의 unit test는 stub 도구를 쓰므로 Poppler/pyhwp 없이 실행된다.
실제 corpus integration test와 Golden quote 진단 test는 두 도구의 frozen version이 없으면 skip한다.
skip을 전체 통과로 해석하지 말고 위 환경에서 다시 실행한다.

## 소개

**D-ask**는 학교생활 중 필요한 정보를 자연어로 질문하고 답변받을 수 있는 **학교 문서 기반 AI 질의응답 시스템**입니다.

학사 일정, 교육과정, 방과후 프로그램, 학생 생활 등 학교와 관련된 정보는 공지사항, PDF, 안내 문서 등 여러 곳에 분산되어 있습니다. 사용자는 필요한 정보를 얻기 위해 직접 문서를 찾고 내용을 확인해야 하며, 비슷한 내용의 문서가 여러 개 존재하거나 정보가 변경된 경우 어떤 내용을 신뢰해야 하는지 판단하기 어렵습니다.

D-ask는 이러한 문제를 해결하기 위해 학교 문서를 검색하고, 질문과 관련된 근거를 찾아 LLM이 해당 근거를 기반으로 답변하도록 합니다.

단순히 답변을 생성하는 것에 그치지 않고 **어떤 문서를 근거로 답변했는지 확인할 수 있는 시스템**을 목표로 합니다.

---

## 핵심 기능

### 학교 정보 질의응답

사용자는 검색어나 문서 위치를 알 필요 없이 자연어로 학교 정보를 질문할 수 있습니다.

```text
생활관 귀사 시간은 몇 시야?
이번 학기 방과후 프로그램 신청 기간이 언제야?
2학년 인공지능소프트웨어과 교육과정을 알려줘.
```

D-ask는 질문과 관련된 학교 문서를 검색하고, 검색된 근거를 바탕으로 답변을 생성합니다.

### 문서 기반 RAG

D-ask의 답변은 LLM이 알고 있는 일반적인 지식에만 의존하지 않습니다.

학교 문서를 파싱하고 검색 가능한 형태로 인덱싱한 뒤, 사용자의 질문과 관련된 문서 조각을 검색하여 LLM의 답변 생성에 활용합니다.

```text
User Query
    ↓
Retrieval
    ↓
Evidence
    ↓
LLM Generation
    ↓
Answer + Citation
```

### 출처 제공

생성된 답변과 함께 답변의 근거가 된 문서를 제공합니다.

이를 통해 사용자는 AI의 답변만 신뢰하는 것이 아니라 **실제 학교 문서를 직접 확인하고 답변의 근거를 검증할 수 있습니다.**

### 근거가 부족한 질문 처리

검색 결과가 존재한다는 이유만으로 항상 답변을 생성하지 않습니다.

질문에 답하기 위한 근거가 충분한지 판단하고, 신뢰할 수 있는 근거가 부족한 경우에는 이를 사용자에게 명확하게 전달하도록 설계합니다.

### 대화형 질문

하나의 질문으로 끝나는 검색뿐만 아니라 이전 대화의 맥락을 활용한 후속 질문을 지원합니다.

```text
사용자: 이번 학기 방과후 신청 기간이 언제야?

D-ask: ...

사용자: 그럼 신청은 어디서 해?
```

두 번째 질문에서도 앞선 대화의 맥락을 고려해 사용자의 의도를 파악합니다.

---

## 시스템 구조

D-ask는 하나의 서비스 내부에서 각 기능의 책임을 분리하는 **Modular Monolith** 구조를 사용합니다.

```text
Client
  │
  ▼
Backend
  │
  ├── Conversation
  ├── Document
  ├── Retrieval
  ├── Generation
  └── Evaluation
```

Backend와 AI 기능을 별도의 서비스로 분리하지 않고 하나의 애플리케이션에서 실행하되, 각 모듈의 역할과 의존성을 분리하여 관리합니다.

---

## Retrieval

D-ask에서 Retrieval은 단순히 벡터 검색 결과를 LLM에 전달하는 역할만 수행하지 않습니다.

학교 문서에서 사용자의 질문에 필요한 근거를 정확하게 찾는 것을 핵심 문제로 보고 검색 시스템을 구성합니다.

검색 품질은 정답 생성과 분리하여 평가하며, 동일한 데이터와 평가 조건에서 여러 검색 방법과 모델을 비교할 수 있도록 설계합니다.

---

## Evaluation

D-ask는 RAG 시스템의 품질을 감각적으로 판단하지 않고 **재현 가능한 평가 데이터와 지표를 기반으로 측정**합니다.

직접 구축한 Golden Dataset을 기준으로 질문마다 필요한 근거와 정답 가능 여부를 정의하고, Retrieval과 Generation을 분리하여 평가합니다.

이를 통해 다음과 같은 질문에 수치와 실험 결과를 기반으로 답할 수 있도록 합니다.

* 검색기가 실제로 필요한 문서를 찾았는가?
* 검색된 근거만으로 질문에 답할 수 있는가?
* 생성된 답변이 검색된 근거를 따르고 있는가?
* 답변의 Citation이 실제 근거와 연결되어 있는가?
* 검색 방식이나 모델을 변경했을 때 실제로 성능이 개선되었는가?

---

## Local LLM Serving

D-ask는 외부 LLM API에만 의존하지 않고 GPU 서버에서 오픈소스 LLM을 직접 서빙할 수 있는 구조를 고려합니다.

이를 통해 모델 추론 과정과 서빙 환경을 직접 제어하고, 실제 서비스 환경에서 처리량, 지연시간, GPU 메모리 사용량 등의 특성을 관찰하고 최적화할 수 있도록 합니다.

---

## 프로젝트 목표

**문서 수집 → 파싱 → 인덱싱 → 검색 → 근거 판단 → 답변 생성 → Citation → 평가 → 서빙**으로 이어지는 RAG 시스템 전체 과정을 직접 설계하고 검증하여, 실제로 측정하고 개선할 수 있는 AI 서비스를 구축하는 것을 목표로 합니다.

특히 다음 세 가지를 중요하게 다룹니다.

**신뢰성** — 답변에 실제 근거가 존재해야 합니다.

**측정 가능성** — 검색 및 생성 품질을 정량적으로 비교할 수 있어야 합니다.

**재현성** — 동일한 조건에서 실험을 다시 실행하고 결과를 비교할 수 있어야 합니다.

## C0 common chunk artifact

구현은 `scripts/c0_chunker.py`이며 역할은 [Benchmark Plan §5](docs/evaluation/retrieval-benchmark-plan.md#5-baseline-controls-p0--c0--s0),
향후 실행 구성의 기록 형식은 [Run Manifest §4.3](docs/evaluation/run-manifest-spec.md#43-component-record)을 따른다.
이번 산출물은 benchmark 실행 전의 공통 입력 준비 보고서다.

C0의 `character`는 Python `str`의 Unicode code point다. 고정 설정은 코드의 `CONFIG`에 있고
생성된 `chunk-report.json`에 전체 설정과 SHA-256이 기록된다. 각 P0 boundary 안에서
`text[start:start+800]`으로 자르며 overlap은 0이다. NFC, strip, whitespace collapse,
소문자화 및 sentence/tokenizer splitting을 적용하지 않는다. 마지막 짧은 chunk는 유지하고
빈 boundary는 chunk를 만들지 않는다. PDF physical page와 HWP BodyText section을 보존하며
P0 boundary 사이의 separator는 어느 boundary에도 속하지 않으므로 chunk에 넣지 않는다.
HWP physical page를 생성하거나 추정하지 않는다.

Chunk ordinal은 boundary 안에서 0부터 시작한다. ID는
`[document_id, boundary_type, boundary_identity, ordinal]`의 canonical JSON SHA-256에
`c0-`를 붙인다. Canonical JSON은 P0와 동일한 UTF-8, `sort_keys=True`, `ensure_ascii=False`,
`indent=2`, `allow_nan=False`, 마지막 LF 형식이다. Document는 Unicode lexical ascending,
boundary는 numeric identity ascending, chunk는 ordinal ascending이다. Offset은 P0 전체
text의 code point 기준 half-open 범위다. Chunk ID의 해석에는 해당 artifact/config hash가 함께 필요하다.

```bash
.venv-p0/bin/python -m scripts.c0_chunker
.venv-p0/bin/python -m scripts.c0_chunker --out-dir /tmp/c0-independent-repeat
.venv-p0/bin/python -m scripts.c0_chunker --verify-dir evaluation/chunked/pilot-v0.1/c0
.venv-p0/bin/python -m unittest tests.test_c0_chunker -v
```

생성은 새 directory에서만 허용한다. P0 report/config/lock/corpus hash, 모든 raw source 및
P0 text bytes를 확인하고 실패하면 중단한다. `--verify-dir`는 기존 report와 payload를
재생성한 bytes와 대조하므로 변경된 ID, provenance, text, 통계, hash 또는 순서를 거부한다.

`evaluation/chunked/pilot-v0.1/c0/chunk-report.json`은 Git 추적 대상으로 유지한다.
`payload.path`는 이 보고서의 directory 기준 상대 경로다. `chunks/common.json`은 P0 text와
같은 원문 파생 데이터 정책으로 Git에서 제외한다. 보고서가 재현 입력 identity, 전체 설정,
문서별 통계 및 payload byte hash를 보존한다.

Stage 1 PASS 후보 `BAAI/bge-m3`, `Qwen/Qwen3-Embedding-0.6B`,
`kakaocorp/kanana-nano-2.1b-embedding`은 향후 모두 이 단일 `chunks/common.json`과 동일 SHA-256을
공유해야 한다. C0 API/CLI에는 candidate/model/tokenizer 인자가 없다. 실제 Stage 2 runner 연결과
실행 시 shared-input 검증은 후속 작업이며, 여기서는 모델/tokenizer를 실행하지 않는다.

### Whole-C0 tokenizer preflight

고정 C0 revision `9faff1db58f79f2881d561124286b3f264677c06`의 공통 입력 검증 evidence는
[preflight report](evaluation/results/c0-tokenizer-preflight-9faff1db-revision-fix.json)에 보존한다.
세 Stage 1 PASS 후보 모두 동일한 159개 raw chunk를 검사했고 overflow는 0이다.
이는 문서 token cap/shared-input 준비 상태이며 Stage 2 실행 완료를 뜻하지 않는다.

`scripts/c0_tokenizer_preflight.py`는 exact-revision local tokenizer snapshot만 읽는다.
모델을 생성하거나 forward하지 않는다. Kanana의 pinned custom code를 확인해 tokenizer의
`pad_token = eos_token` 설정만 적용하며 모델 custom code를 실행하지 않는다.
문서에는 frozen candidate config의 prefix/strip만 적용하고 special tokens를 포함해
padding/truncation 없이 센다. Qwen query preprocessing은 config identity로 보존하며
이번 검사는 document chunk만 대상으로 한다.

```bash
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv-stage1/bin/python -m scripts.c0_tokenizer_preflight --cache-dir /path/to/hub --verify
```

`--verify`는 tokenizer를 다시 실행하고 report 전체 bytes를 대조한다. 생성 시에는 이를
생략하고 새 `--report` 경로를 지정한다. 기존 report를 덮어쓰지 않는다. 이 revision 전용
검사는 frozen commit 존재·HEAD의 ancestor 관계와 frozen 입력 무변경을 요구한다. HEAD equality는 요구하지 않는다. 최초 실행의 HEAD/clean tree/diff 검사는
작업 시작 전에 별도로 통과했다. 실제 실행 환경은 report의 Python/package version에 기록한다.
보고서에는 snapshot 파일 hash, canonical 순서의 chunk ID/raw hash 한 벌, 후보별 token length를
기록하며 raw text를 복제하지 않는다. p95는 nearest-rank, 최대값 동률은 C0 순서상 첫 청크다.

Revision 검증 수정 후 report는 `c0-tokenizer-preflight-9faff1db-revision-fix.json`으로
재생성했다. 기존 `c0-tokenizer-preflight-9faff1db.json`은 이력으로 보존한다.
두 report의 차이는 implementation SHA-256이며 token measurements와 shared inputs는 동일하다.
이전 report는 이전 implementation의 evidence이며 현재 `--verify` 대상은 위 새 report다.

#### C0 동결 범위와 school-v1 (Stage 6-3A)

위 기록은 동결 당시의 것이며 고치지 않는다. 아래는 그 이후의 변경과 그 결과다.

**동결 범위.** `validate_revision`은 `git diff --exit-code 9faff1d -- <pathspec>`가 비어 있어야
통과시킨다. 동결 당시 pathspec은 다음 열 곳이다.

```text
scripts/c0_chunker.py  scripts/p0_parser.py  scripts/stage1_candidates.py
evaluation/chunked  evaluation/parsed  evaluation/corpus  evaluation/datasets
requirements-stage1.lock  requirements-p0.lock
```

**school-v1 제외.** `evaluation/corpus/school-v1`(ADR-010)이 커밋 `6f69df9`로 추가되면서
`evaluation/corpus` 비교가 실패해 Stage 2/3의 `FrozenInputTests` 14건이 막혔다. 다른 아홉 곳은
`9faff1d`와 바이트 단위로 같았다. school-v1은 C0 이후에 생긴 별도 corpus이고 C0 체인은 경로를
모두 `evaluation/corpus/pilot-v0.1`로 고정해 읽으며 `evaluation/corpus`를 스캔하지 않는다. 그래서
`:(exclude)evaluation/corpus/school-v1` 한 항목만 pathspec에 추가했다. 기준 커밋 `9faff1d`와 나머지
아홉 pathspec은 그대로다.

**제외 뒤에도 보호되는 것.** `pilot-v0.1`의 모든 추적 파일(수정·삭제·추적 파일 추가), 다른 형제
corpus 디렉터리, `evaluation/corpus` 바로 아래의 추적 파일, 위 나머지 아홉 곳 전부.
exclude는 `school-v1` 디렉터리 경계에만 적용된다(`school-v1-draft`, `school-v10`은 보호된다).
추적되지 않은(untracked) 새 파일은 이전과 같이 `git diff`가 보지 못한다. 계약은 바뀌지 않았다.
`tests/test_c0_tokenizer_preflight.py::ProtectedScopeTests`가 임시 Git 저장소에서 이를 고정한다.

**기존 report와 현재 구현은 다르다.** `c0-tokenizer-preflight-9faff1db-revision-fix.json`은
`implementation.sha256 = c5981112…`를 기록한다. 이것은 커밋 `95f7eb5`의
`scripts/c0_tokenizer_preflight.py`다(`git show 95f7eb5:scripts/c0_tokenizer_preflight.py`).
이번 변경 뒤 현재 파일의 SHA-256은 `33e8257e…`다. 두 report 모두 수정·재생성하지 않았다.
Stage 2/3 결과물이 고정한 report SHA-256(`88aa294e…`)도 그대로다.

- 기존 report가 증명하는 것: 그 report는 구현 `c5981112…`가 만든 evidence다. 토큰 측정과 shared
  input은 이번 변경과 무관하다(검증 범위만 바뀌었고 토큰화 코드는 같다).
- `--verify`는 현재 구현으로 report 전체를 다시 만들어 바이트 비교하므로, 이 구현에서는 기존
  report와 `implementation` 항목 때문에 실패한다. 이것은 결함이 아니라 구현이 바뀌었다는 표시다.
  이 환경에는 고정 tokenizer 스냅샷이 없어 실제로 실행해 확인하지는 못했고, 코드(`build_report`,
  `main`)로 판단했다.
- 구분하는 법: `sha256sum scripts/c0_tokenizer_preflight.py`와 report의 `implementation.sha256`을
  비교한다. 다르면 report는 이전 구현의 evidence다.

**새 report가 필요한 조건.** 현재 구현으로 `--verify`를 통과시켜야 할 때다. 정확한 revision의
tokenizer 스냅샷이 있는 환경에서 새 이름의 report를 생성한다(기존 파일은 덮어쓰지 않는다). 새
report의 SHA-256은 달라지므로 `REPORT` 상수와 Stage 2/3 결과물이 고정한 입력을 어떻게 할지는 별도
결정이다. 이번 변경은 그 결정을 하지 않았다.

## S0 exact search baseline

`scripts/s0_search.py:search`는 [Benchmark Plan §3.1.1](docs/evaluation/retrieval-benchmark-plan.md#311-chunk-level-retrieval에서-document-level-ranking으로-변환)의
전체 chunk 검색·document max·동점 정렬을 구현한다. 잠정 설정은 모듈의 `CONFIG`에 있으며
실제 실행 기록은 [Run Manifest §4.3](docs/evaluation/run-manifest-spec.md#43-component-record)을 따른다.
NumPy float64에서 입력을 max-absolute scaling 후 L2 정규화하고 cosine을 계산한다.
이미 normalized된 embedding이라고 가정하지 않는다. 모든 chunk를 비교하며 metadata filter는 없다.

입력은 query matrix `(Q, D)`, chunk matrix `(N, D)`, 같은 행 순서의 C0 chunk mappings와
호출 측 document domain의 `document_ids`다. 후보 모델에 관계없이 같은 API를 사용한다.
출력 `SearchResult.queries`는 query 행 순서이며 각 `QueryRanking.documents`에
`(document_id, score)` 전체 순위가 있다. `chunk_scores`는 chunk ID 순서로 모든 점수를 제공한다.
호출 측은 `documents[:k]`로 dedup 이후 K=1/3/5 등을 적용한다. S0에는 K_max 설정이 없다.
`zero_chunk_document_ids`는 chunk가 없는 document 관찰값이며 eligibility 판정이 아니다.
이 문서들은 score 0을 받거나 순위에 삽입되지 않는다.

```python
from scripts.s0_search import search

result = search(query_vectors, chunk_vectors, common_chunks, document_ids=document_ids)
for query_result in result.queries:
    top_three_documents = query_result.documents[:3]
```

S0는 embedding 생성, tokenizer, Golden, metric, Stage 2 runner를 호출하지 않는다.
검증은 synthetic vectors로 수행하며 실제 Stage 2 retrieval 결과가 아니다.
재현 범위는 동일 vector와 NumPy/runtime 환경이다. 실행 환경과 immutable 구현 revision의
고정·기록 및 comparable-run 검증은 후속 실행 준비 작업이다.

```bash
.venv-stage1/bin/python -m unittest tests.test_s0_search -v
```

## Run Manifest 검증

Stage 1~3 실행 기록은 `evaluation/manifests/run-{run_id}.yaml`에 둔다. 계약과 RM1~RM12는
[Run Manifest Spec](docs/evaluation/run-manifest-spec.md) §11이 소유한다. validator는 manifest 한 파일과
그 참조 source/artifact를 검사하는 manifest-scoped 검증과, 여러 manifest의 run_id 유일성·series
frozen control·result 공유를 검사하는 collection-scoped 검증을 분리해 실행한다.

validator 의존성은 CI와 같은 `requirements-evaluation.txt`(Python 3.12)다. application project
환경(`uv run`)에는 이 의존성이 없으므로 `--no-project --with-requirements`로 실행한다.

```bash
EVAL="uv run --no-project --python 3.12 --with-requirements requirements-evaluation.txt"
$EVAL python -m scripts.run_manifest evaluation/manifests                      # 두 범위 모두
$EVAL python -m scripts.run_manifest --scope manifest evaluation/manifests
$EVAL python -m scripts.run_manifest --scope collection evaluation/manifests
$EVAL python -m unittest tests.test_run_manifest -v
```

uv 없이 실행하려면 아래 "평가 테스트 실행"처럼 `requirements-evaluation.txt`를 설치한 환경의
`python`으로 같은 명령을 실행한다.

## 평가 테스트 실행

평가 데이터와 도구의 무결성 테스트는 다음 명령으로 실행합니다.

```bash
python -m pip install -r requirements-evaluation.txt
python -m unittest discover -s tests -p "test_*.py"
```

동일한 테스트는 `main` 브랜치로의 push와 pull request에서 GitHub Actions로도 실행됩니다.
