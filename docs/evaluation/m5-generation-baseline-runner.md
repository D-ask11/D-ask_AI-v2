# M5 Generation Baseline Runner

```
Status: runner contract (not a protocol owner)
```

이 문서는 `scripts/generation_baseline_runner.py`를 어떻게 실행하고 그 artifact가 무엇을 담는지만 적는다. **새로운 metric이나 judge를 정의하지 않는다.** 정의의 owner는 그대로다.

| 대상 | Owner |
|---|---|
| `sufficient()`, `answerable`, `evidence_groups`, hard negative, `required_facts`, `forbidden_claims` | `golden-dataset-spec.md` |
| `Sufficiency@K`, unanswerable의 분모 처리 (§3.2.1), `Evaluable(item, run)` | `retrieval-benchmark-plan.md` |
| EvidenceDecision, `ResponseType`, Citation §25 / §30 | `dask.ai` (`docs/m2-service-baseline.md`) |
| production default retrieval | ADR-004 (`DENSE`) |

**Generation 평가의 owner 문서와 semantic judge contract는 repository에 없다.** Golden §2.3은 judge 구조를 확정 이후로 미뤘다. 그래서 이 runner는 raw 결과와 deterministic structural 값만 만들고, semantic 항목은 사람이 채우는 별도 단계로 분리한다. Run Manifest(`run-manifest-spec.md`)에는 generation stage가 없으므로 manifest는 만들지 않는다. run metadata는 result artifact 안에 있다.

## 1. 비용과 opt-in

full run은 Golden 15문항에 대해 **유료 provider 요청을 문항당 1회, 최대 15회** 보낸다.

```
DASK_EVAL_GENERATION=1                필수. 없으면 아무것도 만들지 않고 exit 2
--provider openai --model <id>        필수. 기본 model은 없다 (또는 DASK_GENERATION_MODEL)
OPENAI_API_KEY                        provider SDK가 읽는다. 이 코드는 설정 여부만 확인하고 값을 읽거나 기록하지 않는다
```

`RecordingLLM`이 선택한 문항 수를 넘는 호출을 막는다. `--dry-run`은 frozen input을 검증하고 계획만 출력한다(호출·model load·비용 없음).

## 2. 실행

```bash
# 비용 없음
.venv/bin/python -m scripts.generation_baseline_runner --provider openai --device cuda --dry-run

# 한 문항 진단 (유료, evaluation/results 밖에 기록)
DASK_EVAL_GENERATION=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python \
    -m scripts.generation_baseline_runner --provider openai --model <MODEL> --device cuda \
    --item-id gd-001 --diagnostic-output /tmp/m5-gen-diagnostic.json

# canonical full run (유료, clean tree 필요)
DASK_EVAL_GENERATION=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 .venv/bin/python \
    -m scripts.generation_baseline_runner --provider openai --model <MODEL> --device cuda --canonical
```

canonical 결과: `evaluation/results/m5-generation-baseline-dense-kanana-c0-<rev8>.json` (덮어쓰지 않는다). 사전 조건은 application `.venv`에 설치된 pyhwp(`uv sync --extra hwp-parser`, production과 같은 single runtime — ADR-006; historical `.venv-p0`는 쓰지 않는다. frozen C0 chunk 일치 검사 포함), 캐시된 Kanana snapshot, clean working tree다. `--diagnostic-output`은 부분 실행·dirty tree를 허용하고 `evaluation/results/` 밖에만 쓴다.

## 3. 무엇이 실행되는가

`build_stack(Settings(...), llm=...)` → production `bootstrap_index` → `AIPipeline.answer_question`. production이 정의한 값(top_k=5, token ceiling, timeout, `RetrievalPresencePolicy`)은 바꾸지 않는다. retrieval은 DENSE, Kanana revision `32c1bcca…`, C0, pilot-v0.1이며 frozen input hash는 `scripts.phase2_runner.load_inputs`가 검사한다. retrieval latency는 같은 production `RetrievalService`의 별도 호출 1회로 측정하고, pipeline 안의 retrieval과 같은 evidence인지 `matches_separate_call`로 기록한다.

## 4. 자동 평가와 manual review

| 항목 | 방식 |
|---|---|
| Retrieval sufficiency | 자동. `stage2_metrics.sufficiency_at_k`. K=primary(5)와 {1,3,5} |
| Citation structural validity | 자동. citation이 이 execution의 evidence에 속하는가 |
| Response type / decision / answerability 관계 | 기록만 (`ANSWERABLE+GROUNDED_ANSWER` 등) |
| Golden role 관찰 | 자동. retrieved·cited 문서의 sufficient / partial / hard negative |
| Latency | 자동. retrieval · pipeline · provider call (ns) |
| `required_facts` | **manual** (`SATISFIED` / `NOT_SATISFIED`) |
| `forbidden_claims` | **manual** (`ABSENT` / `PRESENT`) |
| Answer correctness | **manual** (`PASS` / `FAIL`) |
| Citation support | **manual** (인용 근거가 답을 실제로 뒷받침하는가) |
| Failure category | **manual**, 근거 명시. runner는 추론하지 않는다 |

string matching으로 위 manual 항목을 "정확도"라고 부르지 않는다. 시작 값은 모두 `PENDING`이다.

## 5. Manual review 절차

```bash
.venv/bin/python -m scripts.generation_baseline verify RUN.json
.venv/bin/python -m scripts.generation_baseline review-template RUN.json --output evaluation/results/m5-generation-review-<...>.json
# 사람이 verdict, reviewer, reviewed_at, (선택) failure_category를 채운다
.venv/bin/python -m scripts.generation_baseline review-summary RUN.json REVIEW.json --output SUMMARY.json
```

review file은 run artifact를 수정하지 않는다. 검증기는 Golden 문장·순서 변경, 허용되지 않은 verdict, 근거 없는 category를 거부한다. category는 `RETRIEVAL`, `PARSING/CHUNKING`, `GENERATION`, `CITATION`, `SUFFICIENCY_POLICY`, `TEMPORAL`, `UNKNOWN`이고 basis는 `MANUAL_REVIEW` 또는 run에 기록된 `signals`를 인용하는 `DETERMINISTIC_EVIDENCE`다.

## 6. 알려진 pipeline 성질 (결과 해석 시)

- production sufficiency policy는 "evidence가 하나라도 있으면 SUFFICIENT"이므로 unanswerable Golden item(`gd-010`, `gd-011`, `gd-014`)도 provider에 도달한다.
- `GROUNDED_ANSWER`는 citation ≥ 1이 필수이고 generation abstention의 표현이 미정이므로, evidence 없이 abstain하는 응답은 `SystemFailure(LLM)`이 된다. runner는 이를 `SYSTEM_FAILURE`와 raw completion으로 기록하며 `INSUFFICIENT_EVIDENCE`로 바꾸지 않는다.
- n=15의 latency 요약은 benchmark가 아니다.
