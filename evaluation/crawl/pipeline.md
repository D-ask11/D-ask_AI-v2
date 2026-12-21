# 자동 문서 파이프라인 (운영 메모, 비규범)

규범 문서가 아니다. 말뭉치 정의는 `docs/evaluation/corpus-manifest-spec.md`, 인덱싱 계약은 System-Architecture/ADR이 소유한다.

```text
수집(dsmhs_site, doc_crawler)  →  verify  →  manifest  →  validate  →  embed(cache)  →  test index  →  probe
```

## 범위(scope) 정책

`evaluation/crawl/collection-policy.json` 은 처리할 사이트 범위(호스트 + 경로 접두사 + 적용 종류)와, 범위별로 **쓰지 않는 출처**(`excluded_sources`: 저작권 보호 대상 표현물, 사유 필수)만 가진다.
이 파일은 처리 범위만 정한다. 정적 페이지는 [이용 조건과 승인](site-pages.md#이용-조건과-승인-이용-조건은-아직-결정하지-않았다)에 따라 버전별로 이용 조건을 확인한 뒤 처리한다.

- 구분 기준: 표·일정·주소·전화·과목 편제·수수료 같은 **공개 사실 정보**는 처리하고, 교장 인사말·일반 제도 해설처럼 **저작 표현물**은 제외한다. 이 구분은 법률 판단이 아니라 프로젝트의 보수적 분류이며, 판단이 바뀌면 이 파일의 목록만 고친다.
- 학교 저작권 정책(`/copyright.do`)은 공공누리 표시가 없으면 사전 협의를 요구하고, 수집한 페이지에서 표시를 찾지 못했다. 이 사실은 각 항목의 provenance(`terms_at_collection`)에 그대로 남는다.
- robots.txt, 로그인·접근 제한, 3초 요청 간격은 크롤러에, 개인정보 검사는 verify 단계에 그대로 있다.
- 기존 `dsmhs_site approve/export` 는 수동 경로로 남아 있고 바뀌지 않았다.

## 단계와 격리 사유

| 단계 | 하는 일 | 격리 사유 |
| --- | --- | --- |
| intake | 페이지 버전별 승인 기록·원본 HTML 검증 후 첨부와 함께 처리 | `TERMS_UNVERIFIED`, `INTEGRITY_FAILED`, `VERSION_GAP`, `STORE_UNREADABLE`, 크롤러가 저장 전 거절한 것 `NOT_STORED`(본문 없음 등), `PII_SUSPECTED`(reviews.jsonl) |
| verify | 범위 → 제외 출처 → 출처 검증 → 원본 무결성 → 운영 파서 + C0 chunk → PII → 중복 | `NO_SCOPE_POLICY`, `NOT_COVERED`, `PROTECTED_EXPRESSION`, `SOURCE_UNVERIFIED`, `INTEGRITY_FAILED`, `PARSE_FAILED`, `NO_CHUNKS`, `PII_SUSPECTED` |
| manifest | `document_id = {topic}-v{n}`, `supersedes` = 같은 URL의 검증된 직전 버전 | — |
| validate | `corpus_tools.validate` + `validate_corpus_package` | 실패하면 후보 패키지를 만들지 않는다 |
| embed | 청크 텍스트 + 임베더 신원 키의 캐시 | 바뀐 문서의 청크만 임베딩 |
| index | 운영 시작 경로(`load_corpus(active_only)` → `bootstrap_index`)로 **시험** 인덱스 | 구버전은 색인되지 않음 |
| probe | 문서별 자기 문장 검색, 질의별 근거 + 출처 표시 | 못 찾는 문서가 있으면 후보 승격 안 함 |

`published_at`, `target_academic_year` 는 근거를 수집하지 않았으므로 `null` 로 둔다. 같은 출처(같은 페이지/같은 첨부 이름)의 새 버전만 이전 버전을 대체한다. 서로 다른 출처 사이의 `supersedes` 는 만들지 않는다.
중복 본문은 한 번만 남기고 `duplicates` 로 보고한다. 중간 버전이 빠지거나 출처 URL이 바뀌면 후속 버전을 `VERSION_GAP`으로 격리한다. 이전 후보 중 승인 기록의 해시가 없는 TXT는 승격할 수 없다. 이용 조건 확인 후 후보를 다시 생성한다.

## 명령

```bash
# 계획만 (네트워크·쓰기·모델 없음)
python -m scripts.dsmhs_pipeline run --store evaluation/crawl/dsmhs-pages-store \
    --state evaluation/crawl/dsmhs-pipeline-store --embedder test-hash --dry-run
# 실행: 검증 → 후보 패키지 → 시험 인덱스 (--collect 를 붙이면 먼저 허용 페이지 수집, 네트워크)
python -m scripts.dsmhs_pipeline run --store ... --state ... --embedder test-hash --query "질문"
# 임의 말뭉치 패키지의 시험 인덱스 점검
python -m scripts.dsmhs_pipeline index-check --manifest evaluation/corpus/pilot-v0.1/manifest.jsonl --state ... --embedder test-hash \
    --pdftotext scripts/pdftotext-22.02/pdftotext --hwp-python .venv/bin/python
# 후보를 대상 디렉터리로 (기본은 계획만, --apply 가 있어야 변경, 이전 대상은 <target>.prev 로 보존)
python -m scripts.dsmhs_pipeline promote --state ... --target <dir> [--apply]
```

`--embedder test-hash` 는 연결 확인용 시험 임베더다(검색 품질을 말해 주지 않는다). 운영 모델은 `--embedder frozen`(torch/transformers 필요)이다.
### 임베딩 dtype: frozen(float32)과 bfloat16 은 다른 실행이다

- `--embedder frozen` (기본 `--dtype float32`)은 동결 프로토콜 그대로다. fp32 가중치는 약 8.4 GB 라 RAM 이 부족하면 모델 적재 직후 프로세스가 종료된다.
- `--dtype bfloat16` 은 같은 모델·revision 을 bf16(약 4.2 GB)으로 올리는 **프로토콜 이탈**이다. 어댑터는 그대로 두고 적재 호출만 그 동안 감싼다.
- 캐시 신원(`embeddings/<sha256(identity)[:16]>.jsonl`, 키는 `sha256(identity \0 청크 텍스트)`)은 동결 후보의 모든 필드(model, revision, prefix, pooling, dtype …)의 JSON 이다. bf16 은 `dtype=bfloat16`, `frozen_protocol_dtype=float32`, `frozen_protocol_conformant=false` 가 더해져 **파일도 키도 달라진다.** bf16 벡터는 fp32 실행으로 읽히지 않고, 그 반대도 같다. 기본(fp32) 신원은 바뀌지 않았다.
- bf16 결과는 Stage 1·2 의 fp32 평가와 비교하지 않는다.
- **현재 검증된 것은 bf16 실행뿐이다. fp32(동결 프로토콜) 실행은 RAM 부족으로 미검증이다.** 상태와 이어서 할 일은 [handoff.md](handoff.md).

```bash
python -m scripts.dsmhs_pipeline run --store evaluation/crawl/dsmhs-pages-store --state evaluation/crawl/dsmhs-pipeline-store \
    --embedder frozen --dtype bfloat16 --top-k 5 --query "질문"      # 매니페스트 → 청킹 → 임베딩 → 인덱스 → 검색 + 인용
```

생성(gpt-5.4-mini) 단계는 이 CLI 의 범위가 아니다. 운영 앱(`create_openai_app`)을 같은 후보 패키지로 띄워 `/api/v1/chat` 으로 묻는다.

상태 디렉터리(`candidate/`, `candidate.prev/`, `embeddings/`, `quarantine.json`, `runs.jsonl`)는 `.gitignore` 의 `evaluation/crawl/*-store/` 아래에 둔다.

## 한계

- 운영 인덱스는 시작 시 한 번 메모리에 만들어지는 구조(영속 벡터 저장소 없음)다. "바뀐 것만 임베딩"은 임베딩 캐시로 구현했고, 파싱·청킹은 결정적이라 시험 인덱스를 만들 때마다 다시 돈다. 서비스는 새 패키지를 읽으려면 재시작해야 한다.
- 게시판 글·첨부(`/boardCnts/`)는 robots.txt 가 막고 허가도 미확인이라 이 파이프라인의 입력이 아니다.
- `promote` 는 후보 패키지를 복사할 뿐 서비스 설정(`corpus_manifest_path`)이나 운영 말뭉치를 바꾸지 않는다.
