# 다른 머신(맥북)에서 이어서 하기 (운영 메모, 비규범)

이 문서는 상태와 절차의 기록이다. 정책·계약은 정의하지 않는다(소유 문서: `docs/evaluation/corpus-manifest-spec.md`, `docs/product/api-specification.md` 등).
실제 수집 데이터, `.env`, 모델 캐시는 Git 에 없다. 아래 절차로 옮긴다.

## 1. 검증 상태 (사실만)

아래 16건을 사용한 실행은 승인 검사 도입 전의 기록이다. 당시 후보는 승격하거나 재사용하지 않는다. [정적 페이지 이용 조건](site-pages.md)을 확인하고 해당 버전 승인 후 새 후보를 생성한 경우에만 모델 실행과 병합 검증을 진행한다.

| 항목 | 상태 |
|---|---|
| 정적 페이지 18개 → 16개 색인(청크 46, 임베딩 46, 1792차원), 16/16 자기 검색, 두 검증기 통과 | **bf16 으로 검증됨** |
| 같은 실행의 gpt-5.4-mini 답변·인용 E2E(7개 질문, 6개 정상) | **bf16 으로 검증됨** |
| **fp32(동결 프로토콜) 임베딩 실행** | **미검증.** 개발 머신 RAM 7.6 GB < fp32 가중치 8.4 GB 라 모델 적재 직후 프로세스가 종료됨(두 번 시도) |
| bf16 결과 ↔ Stage 1·2 fp32 평가 비교 | **하지 않음, 할 수 없음**(프로토콜 이탈) |
| 기존 pilot PDF/HWP 와 신규 16건의 병합 인덱스 | **미검증.** 매니페스트·검증기·활성 선택까지만 확인(파싱에 docker `pdftotext 22.02` 필요, 엔진 중지) |
| 정적 페이지 수집 중 10개는 본문 없음(이미지/빈 페이지), 2개는 범위 정책으로 제외 | 미반영(OCR 필요 / 제외 사유는 `collection-policy.json`) |
| 수수료 질의 실패 | 원인 = 밀집 검색의 "문서당 최고 점수 청크 1개" 집계. 검색·청킹은 변경하지 않음 |
| 테스트(개발 머신) | `tests` 782 passed / 33 skipped. `tests_app` 7813 passed / 1461 skipped / 8 failed / 46 errors — 실패·오류는 모두 docker `pdftotext 22.02` 부재(또는 그로 만드는 git-ignored C0 산출물) + 기존 NEIS systemd 1건 |

캐시는 dtype 별로 갈라진다: bf16 벡터는 fp32 실행에서 읽히지 않는다(`pipeline.md` "임베딩 dtype"). fp32 는 처음부터 다시 임베딩한다.

## 2. 환경 구성 (맥북)

- Python 3.12 (`pyproject.toml`: `>=3.12,<3.13`). 임베딩 어댑터의 device 는 `cpu` / `cuda` 뿐이다(자동 대체·mps 없음) → 애플 실리콘에서는 CPU fp32. **여유 RAM 약 10 GB 이상** 필요(가중치 8.4 GB).
- `requirements-stage1.lock` 은 `x86_64-manylinux` 용이라 맥에서 쓸 수 없다. 맥에서는 추적되는 `uv.lock` 을 쓴다(의존성 파일은 수정하지 않는다).

```bash
git fetch origin && git checkout feat/website-crawler
uv sync --frozen --extra embedding --extra generation-openai --extra hwp-parser   # 가상환경 .venv
```

- **버전 차이 주의.** 개발 머신에서 검증한 버전은 `torch 2.9.1`, `datasets 4.5.0`, `urllib3 2.7.0`(Stage 1 lock 값)이고 `uv.lock` 은 `torch 2.14.0`, `datasets 4.8.5`, `urllib3 2.8.0` 이다(`transformers 4.57.6`, `huggingface-hub 0.36.2`, `openai 2.54.0`, `numpy 2.5.3` 은 같음). fp32 검증은 Stage 1 증거와 맞추려면 검증한 버전으로 맞춘 뒤 실행하고, 쓴 버전을 결과에 적는다:
  ```bash
  uv pip install torch==2.9.1 datasets==4.5.0      # .venv 에만 적용, 의존성 파일은 그대로
  ```
- 모델은 고정 revision(`32c1bcca1456e32614f23095f8489f2b2a6153f3`, `trust_remote_code`)으로 처음 실행할 때 내려받는다(약 3.9 GB). `~/.cache/huggingface` 를 복사하지 않아도 된다.
- 생성 단계에는 `OPENAI_API_KEY` 가 필요하다. 키는 새 머신에서 직접 만든 `.env`(git-ignored)에 두고 메신저·저장소로 옮기지 않는다.
- PDF/HWP 파싱은 `pdftotext 22.02.0` 만 허용된다. 맥에서는 Docker Desktop 을 켜고 `scripts/pdftotext-22.02/README.md` 대로 이미지를 만든다. arm64 이미지의 추출 결과가 x86 과 같은지는 **확인하지 않았다**(P0 동결 증거는 x86).
- HWP 는 `--hwp-python .venv/bin/python`.

## 3. Git 밖 데이터 옮기기

| 대상 | 크기(개발 머신) | 필요? | 방법 |
|---|---|---|---|
| `evaluation/crawl/dsmhs-pages-store/` (수집한 정적 페이지 원본 HTML + 상태) | 1.4 MB | **필요**(추가 크롤링 없이 같은 입력 재사용) | 아래 tar |
| `evaluation/corpus/pilot-v0.1/raw/` (기존 PDF/HWP 7건) | 0.9 MB | **필요**(병합 검증) | 아래 tar. 매니페스트의 sha256 과 비교됨 |
| `evaluation/corpus/school-v1/raw/` | 개발 머신에도 **없음** | 해당 시 | 원본 확보 절차는 `evaluation/corpus/school-v1/archive-plan.md` |
| `evaluation/crawl/dsmhs-pipeline-store/` | 2.1 MB | 불필요 | `candidate/` 는 pages-store 에서 결정적으로 다시 만들어진다. 안의 임베딩 캐시는 bf16 용이라 fp32 에 쓸 수 없다(bf16 결과를 대조하려면 복사해도 됨) |
| `.env`, HF 모델 캐시 | — | 옮기지 않음 | 위 2절 |

```bash
# 개발 머신
cd D-ask-v2
tar czf /tmp/dask-data.tgz evaluation/crawl/dsmhs-pages-store evaluation/corpus/pilot-v0.1/raw
shasum -a 256 /tmp/dask-data.tgz > /tmp/dask-data.tgz.sha256
# 맥북 (scp, USB 등으로 두 파일을 옮긴 뒤 저장소 루트에서)
shasum -a 256 -c dask-data.tgz.sha256 && tar xzf dask-data.tgz
git status --short evaluation/        # git-ignored 이므로 변화 없어야 한다
```

옮긴 데이터 확인(네트워크·모델 없음):

```bash
.venv/bin/python -m scripts.dsmhs_pipeline run --store evaluation/crawl/dsmhs-pages-store \
    --state evaluation/crawl/dsmhs-pipeline-store --embedder test-hash --dry-run
# 미승인 상태에서는 TERMS_UNVERIFIED로 보류되며 후보가 생성되지 않는다.
.venv/bin/python -m scripts.corpus_tools --corpus evaluation/corpus/pilot-v0.1 validate
```

## 4. 맥북에서 재개할 작업 (순서)

1. 위 환경·데이터 확인, `tests`·`tests_app` 중 이번 브랜치 관련 파일 통과 확인.
2. **이용 조건 확인과 승인 후 fp32 실행(미검증 항목)**
   ```bash
   .venv/bin/python -m scripts.dsmhs_pipeline run --store evaluation/crawl/dsmhs-pages-store \
       --state evaluation/crawl/dsmhs-pipeline-store --embedder frozen --top-k 5 \
       --query "졸업증명서를 발급받으려면 수수료가 얼마인가요?" --query "2027학년도 신입생 원서 접수는 언제인가요?"
   ```
   `--dtype` 를 주지 않으면 fp32 다(신원이 다르므로 46개 전부 새로 임베딩, CPU 에서 수십 분). 끝나면 bf16 결과(1순위 문서, 점수)와 나란히 기록하고 `handoff.md` 1절을 갱신한다.
3. docker `pdftotext 22.02` 가 준비되면 기존 pilot + 신규 16건 병합 인덱스를 실제로 만든다(`index-check` 로 병합 패키지를 지정, `--pdftotext scripts/pdftotext-22.02/pdftotext --hwp-python .venv/bin/python`). 병합 패키지는 임시 디렉터리에 만들고 저장소·운영 인덱스는 건드리지 않는다.
4. 같은 도구로 실패 7건(C0 산출물 의존)과 `test_hybrid_runtime` 등 46 오류 재실행.
5. 별도 판단 대기: 수수료 질의의 청크 집계 문제(검색 변경은 이 브랜치 범위 밖), 이미지 페이지 OCR, `dsmhs_posts.py` 의 문서별 승인 흐름 유지 여부.
