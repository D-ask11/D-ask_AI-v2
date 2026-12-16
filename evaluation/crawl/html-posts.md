# M7 HTML 게시글 본문·첨부 수집 — 운영 메모와 알려진 한계

> 작업 기록(비정본)이다. manifest 필드·`source_type`·`source_attachment_name`의 의미는 `docs/evaluation/corpus-manifest-spec.md`가 소유한다. 도구: [`scripts/dsmhs_posts.py`](../../scripts/dsmhs_posts.py). 테스트: `tests/test_dsmhs_posts.py`, `tests_app/test_dsmhs_posts_pipeline.py`.

## 흐름

목록 → 상세(`s=dsmhs` 명시) → 제목·`viewBox` 본문 → NFC 정규화 → 개인정보 검사(저장 전) → `content_sha256` → NEW/CHANGED/UNCHANGED → `posts/{post_key}/v{n}/` → 사람이 `approve` → `export`(manifest **제안**과 raw 파일) → 사람이 `document_id`·`topic_slug`·`target_academic_year`·`supersedes`를 정해 코퍼스에 반영 → `corpus_tools validate`.

- 요청은 모두 `doc_crawler.Fetcher`를 거친다(robots.txt, 허가 파일과 감사 로그, 3초 간격, 재시도). 저장소의 `permission-dsmhs.json`은 `verified=false`라 지금은 게시판 요청이 **보내기 전에 거부된다**.
- **본문과 첨부는 따로 판단한다.** 본문이 비었거나(`EMPTY_BODY`) 첨부 참조뿐이어도(`ATTACHMENT_REFERENCE_ONLY`) PDF·HWP·HWPX 첨부는 수집한다. 개인정보·출처 불일치·날짜 불일치·제목 키워드·상세 읽기 실패로 제외된 게시글은 첨부도 요청하지 않는다.
- 첨부는 기존 `dsmhs_board.collect_post_attachments` → `doc_crawler.collect_attachment` → `CrawlStore`로 받는다(파일 서명 검사, SHA-256 NEW/CHANGED/UNCHANGED, 내용 주소형 blob, 파일별 이력). 같은 저장소 폴더의 `state.json`·`blobs/`가 파일 사실의 유일한 기록이고, `posts/{post_key}/attachments.json`은 게시글과의 연결(첨부 URL, 게시판·게시글 ID, 마지막 다운로드 결과)과 검토 상태(`PENDING`·`APPROVED`·`CHANGED_SINCE_APPROVAL`·`NOT_COLLECTED`, 승인한 파일 버전과 SHA-256)만 갖는다.
- **첨부 검토(`review`):** 운영 파서(`wiring.build_parser`)로 첨부를 파싱하고 본문과 같은 정규식으로 검사한다. 결과(`NO_PATTERN_FOUND`·`PII_PATTERN_FOUND`·`NO_TEXT`·`PARSE_FAILED`, 패턴 종류·개수, 글자 수)는 **파일 SHA-256마다** `attachments.json`에 남고 원문은 저장·출력하지 않는다. 파일이 바뀌면 새 SHA-256에는 결과가 없으므로 다시 검토해야 한다. PDF·HWP 도구(pdftotext 22.02.0, pyhwp 0.1b15)가 없으면 아무 결과도 기록하지 않고 멈춘다. 승인 규칙: 검토 전 승인 불가, `NO_TEXT`·`PARSE_FAILED`는 승인 불가(색인도 불가, OCR·전사는 별도 결정), `PII_PATTERN_FOUND`는 사람이 원본을 확인하고 `--manual-review-note`로 사유를 남겨야 승인. `export`도 승인된 SHA-256의 검토 결과를 다시 확인한다. `NO_PATTERN_FOUND`는 "정규식에 걸린 것이 없다"는 뜻이지 개인정보가 없다는 뜻이 아니다.
- 첨부는 `approve-attachment`로 파일 버전마다 따로 승인한다. `export`는 승인된 본문 버전과 승인된 첨부 버전을 **각각 별도의 manifest 제안**으로 내보내며 `provenance.post_key`로 같은 게시글임을 잇는다. 본문 snapshot은 첨부 내용을 담지 않는다(`attachments_in_snapshot: false`).
- 저장소 위치는 `evaluation/crawl/dsmhs-posts-store/`(git 제외, `.gitignore`의 `evaluation/crawl/*-store/`).

## 사람이 직접 확보한 문서 등록 (`ingest-saved`, 네트워크 요청 없음)

학교의 자동 수집 허가 전에도, 사람이 브라우저로 연 공개 게시글을 같은 파이프라인에 넣는다. 게시글 하나당 폴더 하나. 입력 폴더는 공식 문서 원본을 담으므로 **저장소 밖**(예: `~/dask-inbox/`)에 둔다(`.gitignore`는 `evaluation/crawl/*-store/`만 제외한다):

```text
~/dask-inbox/
  9655550/                         # 폴더 이름은 자유. 식별은 source.json으로 한다
    source.json                    # {"board_id": "54793", "post_id": "9655550", "published_at": "2026-03-05"}
    page.html                      # (선택) 브라우저 "다른 이름으로 저장 → 웹페이지, HTML만"
    attachments/                   # (선택) 게시글에서 내려받은 첨부. 파일 이름 = 화면의 첨부 이름
      [안내용]2026학년도 전학년 교과용도서 목록(20260203).pdf
```

- `source.json` 키는 `board_id`, `post_id`(숫자 문자열, 필수), `published_at`(`YYYY-MM-DD` 또는 생략), `attachments`(선택: `{"화면의 첨부 이름": "attachments/ 아래 실제 파일 이름"}`, 브라우저가 이름을 바꿨을 때), `note`뿐이다. **URL을 직접 적지 않는다.** 원본 게시글 URL은 허용된 게시판(54793·54794)과 게시글 번호로 만든다. 54813(로그인)과 다른 게시판은 거부한다.
- `page.html`이 있으면 수집기와 같은 검사를 한다: 게시글 페이지인지(로그인 화면 거부), 첨부 링크의 `s`·`m`, 브라우저가 남긴 `saved from url`이 다른 게시글이면 거부, `source.json`의 날짜와 페이지 작성일 불일치 거부, 제목 제외어, **저장 전 개인정보 검사**, 본문 정규화·버전. 넣은 파일은 **페이지에 실린 첨부여야 한다**(아니면 폴더 전체 거부). 페이지에 있는데 넣지 않은 첨부는 `NOT_PROVIDED`로 남는다.
- `page.html` 없이 첨부만 넣을 수 있다. 출처는 사람이 밝힌 게시판·게시글 번호이고, 페이지와 대조하지 않았다는 사실(`seen_in_latest_detail: null`)이 남는다. 제목을 지어내지 않으므로 내보낸 제안에는 `title`이 없고 사람이 채워야 validator를 통과한다. **학교 홈페이지 게시글이 아닌 문서(메일로 받은 파일 등)는 이 명령으로 등록할 수 없다.**
- 수집 방식은 본문 버전(`acquisition`, 저장 페이지의 SHA-256 `acquisition_evidence`)과 첨부 파일 SHA-256마다(`acquired_by`) 기록된다. 해시에는 들어가지 않아, 같은 내용을 크롤러와 사람이 각각 가져와도 버전은 하나다. 별도 저장소는 없다.

```bash
S=evaluation/crawl/dsmhs-posts-store
.venv/bin/python -m scripts.dsmhs_posts ingest-saved --store $S --inbox ~/dask-inbox/     # 폴더 여러 개 (한 폴더만이면 그 폴더 경로)
.venv/bin/python -m scripts.dsmhs_posts review --store $S --pdftotext scripts/pdftotext-22.02/pdftotext
.venv/bin/python -m scripts.dsmhs_posts report --store $S
.venv/bin/python -m scripts.dsmhs_posts approve --store $S --post-key dsmhs-54793-9655550 --version 1
.venv/bin/python -m scripts.dsmhs_posts approve-attachment --store $S --post-key dsmhs-54793-9655550 --name "<첨부 이름>"
.venv/bin/python -m scripts.dsmhs_posts export --store $S --out <staging-dir>
```

## 알려진 한계 (해결하지 않았다)

1. **제목은 색인 본문에 없다.** `content.txt`에는 스펙의 "게시글 본문 snapshot" 정의에 따라 본문만 있다. 제목은 metadata·manifest `title`·citation 출처 이름에는 있지만 청크 텍스트에는 없다. 본문이 제목을 반복하지 않는 게시글은 **제목 단어로만 묻는 질의에서 검색되지 않을 수 있다.** 이 문서들을 서빙하기 전에 retrieval 평가에서 제목 기반 질의 세트로 측정해야 한다(예: 질의 = 게시글 제목의 핵심어, 기대 = 해당 문서가 top-k 안). 결과가 나쁘면 선택지는 (a) 스펙을 바꿔 snapshot 첫 줄에 제목을 넣는 것, (b) 검색 단계에서 `title`을 함께 색인하는 것이며 둘 다 별도 결정이다.
2. **개인정보 검사는 정규식이다.** 주민등록번호형, 휴대전화, 이메일만 찾는다. 사람 이름, 주소, 학번, 이미지 속 정보, 자유 형식 식별자는 찾지 못한다. 학교 기관 이메일도 개인 이메일과 구별하지 않고 모두 검토 대상으로 보낸다(보수적). 걸린 게시글은 원문을 저장하지 않고 `reviews.jsonl`에 게시글 식별 정보와 패턴 종류·개수만 남긴다. 검사를 통과한 본문도 서빙 전 사람의 검토가 필요하다.
3. **"첨부 참조뿐인 본문" 판정은 휴리스틱이다.** 첨부를 가리키는 짧은 문장과 제목을 반복하는 줄을 빼고 남은 글자·숫자가 40개 미만이면 제외한다. 짧지만 실제 정보가 있는 공지를 떨어뜨리거나, 긴 인사말만 있는 본문을 남길 수 있다.
4. **같은 게시글의 본문과 첨부가 중복으로 검색될 수 있다.** 본문 TXT와 첨부 record는 별도 문서라 같은 내용(일정·대상)이 두 번 검색 결과에 오를 수 있다. retrieval·reranker는 바꾸지 않았다. 첨부가 있는 게시글의 본문 내보내기는 2026-12-09 정본 변경(스펙 §4.1·M10, ADR-013 Updated)으로 허용됐다(`EXPORT_POSTS_WITH_ATTACHMENTS = True`).
4a. **같은 게시글의 본문과 첨부는 같은 `topic_slug`로 등록할 수 있다**(2026-12-10, 스펙 §8.3 co-published). 조건은 같은 `source_url`, 서로 다른 `source_attachment_name`, 같은 non-null `published_at`이다. 본문 둘이나 같은 첨부 이름 둘은 버전이므로 여전히 `supersedes`로 이어야 한다. 남는 위험: 게시글 수정 때 **이름이 바뀐** 대체 첨부는 co-published로 보이므로 등록하는 사람이 `supersedes`를 명시해야 한다.
4b. **첨부 개인정보 검사는 정규식 수준이다**(`review`, 한계 2와 같다). 이미지형 PDF처럼 텍스트가 없는 파일은 `NO_TEXT`로 막히고 검사되지 않는다. 지워야 할 파일은 기존 `CrawlStore.purge`로 지운다(승인된 파일을 지우면 `export`가 실패해 알린다).
4c. **한 게시글에 이름이 같은 첨부가 둘 있으면 구별하지 못한다.** `CrawlStore`의 키가 `{post_id}/{첨부명}`이기 때문이다(기존 동작).
5. **표는 행 단위 평문이다.** 셀을 ` | `로 이어 한 행을 한 줄로 만든다. 병합 셀, 열 머리글과 값의 대응, 비어 있는 끝 셀은 복원하지 않는다(ADR-013 §3.6과 같은 성격).
6. **하지 않는 것(이번 범위 밖):** 증분 커서, 삭제 감지, 스케줄러, OCR.
6a. **파싱 환경(로컬, Ubuntu 26.04 WSL).** pyhwp 0.1b15와 그 의존성은 `uv.lock`의 버전으로 `.venv`에 pip 설치했다. pdftotext 22.02.0은 apt에 없어 [`scripts/pdftotext-22.02/`](../../scripts/pdftotext-22.02/README.md)의 Docker 이미지가 그 바이너리만 제공한다(파서의 버전 검사는 그대로). 이 조합으로 pilot 7문서(PDF 6, HWP 1)의 파싱 결과가 동결된 P0 parse report의 텍스트 SHA-256과 모두 같았다(2026-12-10). 같은 게시글을 다시 수집하면 해시로 변경만 판단한다.
7. **실사이트 검증 없음.** 본문 구조(`div.viewBox`)는 2026-11-03에 받은 상세 페이지 fixture와 D-ask v1의 선택자에 근거한다. 허가가 확인되기 전에는 실제 요청을 보내지 않았다.
